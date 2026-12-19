import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.models import Variable
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

# Основа: nyc_taxi_incremental_load_v3.py из обновлённого архива ЛР 8.
CLICKHOUSE_CONN_ID = "click_test"
WATERMARK = "online_retail_processed_until"
INITIAL_WATERMARK = "2000-01-01 00:00:00.000"
RAW = "staging.online_retail_raw"
CLEAN = "storage.online_retail_clean"
ERRORS = "staging.online_retail_errors"
NEW_RAW_CONDITION = f"""
    record_inserted_at > toDateTime64(
        '{{{{ var.value.get("{WATERMARK}", "{INITIAL_WATERMARK}") }}}}',
        3, 'Europe/Moscow'
    )
"""

VALID_COLUMNS = """
    invoice_no, stock_code, description, event_time, quantity, unit_price,
    customer_id, country, total_price, _topic, _partition, _offset,
    raw_record_inserted_at
"""
ERROR_COLUMNS = """
    InvoiceNo, StockCode, Description, InvoiceDate, InvoiceMonth, DayOfWeek,
    Quantity, UnitPrice, CustomerID, Country, TotalPrice,
    _topic, _partition, _offset, _error, _raw_message,
    raw_record_inserted_at, error_reason
"""


def on_failure_alert(context):
    task_instance = context["task_instance"]
    logging.error(
        "[ALERT] %s.%s failed in run %s",
        task_instance.dag_id,
        task_instance.task_id,
        task_instance.run_id,
    )


def clickhouse():
    return ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)


def interval_condition(column, start, end):
    return f"""
        {column} > toDateTime64('{start}', 3, 'Europe/Moscow')
        AND {column} <= toDateTime64('{end}', 3, 'Europe/Moscow')
    """


def load_branch(batch, target, view, columns):
    if batch["end"] is None:
        return 0

    start, end = batch["start"], batch["end"]
    hook = clickhouse()
    condition = interval_condition("raw_record_inserted_at", start, end)
    count_sql = f"SELECT count() FROM {target} WHERE {condition}"
    rows_before = int(hook.get_first(count_sql)[0])
    hook.run(f"""
        INSERT INTO {target} ({columns})
        SELECT {columns}
        FROM {view}(inserted_at_start = '{start}', inserted_at_end = '{end}')
        WHERE (_topic, _partition, _offset) NOT IN
        (
            SELECT _topic, _partition, _offset
            FROM {target}
            WHERE {condition}
        )
    """)
    rows_after = int(hook.get_first(count_sql)[0])
    inserted_rows = rows_after - rows_before
    logging.info(
        "Rows inserted into %s by this attempt: %s. Total stored for the batch: %s",
        target,
        inserted_rows,
        rows_after,
    )
    return inserted_rows


with DAG(
    dag_id="online_retail_incremental_etl_dag",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "sla": timedelta(minutes=15),
        "on_failure_callback": on_failure_alert,
    },
    tags=["clickhouse", "online_retail", "lab8"],
):
    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql=f"SELECT count() FROM {RAW} WHERE {NEW_RAW_CONDITION}",
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 10,
        soft_fail=True,
    )

    @task_group(group_id="load_group")
    def load_group():
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql=f"""
                SELECT toString(maxOrNull(record_inserted_at))
                FROM {RAW}
                WHERE {NEW_RAW_CONDITION}
            """,
            do_xcom_push=True,
        )

        @task
        def batch_bounds(result):
            return {
                "start": Variable.get(WATERMARK, default_var=INITIAL_WATERMARK),
                "end": result[0][0],
            }

        @task
        def load_valid_data(batch):
            return load_branch(
                batch, CLEAN, "staging.online_retail_valid_view", VALID_COLUMNS
            )

        @task
        def load_error_data(batch):
            return load_branch(
                batch, ERRORS, "staging.online_retail_errors_view", ERROR_COLUMNS
            )

        wait_for_new_raw_data >> get_max_raw_inserted_at
        batch = batch_bounds(get_max_raw_inserted_at.output)
        return {
            "batch": batch,
            "valid": load_valid_data(batch),
            "errors": load_error_data(batch),
        }

    @task
    def check_results(batch, valid_rows, error_rows):
        summary = {
            "inserted_rows": valid_rows,
            "inserted_errors": error_rows,
            "stored_rows": 0,
            "stored_errors": 0,
        }
        if batch["end"] is not None:
            condition = interval_condition(
                "record_inserted_at", batch["start"], batch["end"]
            )
            stored_condition = interval_condition(
                "raw_record_inserted_at", batch["start"], batch["end"]
            )
            expected, stored_rows, stored_errors = clickhouse().get_first(f"""
                SELECT
                    (SELECT count() FROM {RAW} WHERE {condition}),
                    (SELECT count() FROM {CLEAN} WHERE {stored_condition}),
                    (SELECT count() FROM {ERRORS} WHERE {stored_condition})
            """)
            summary["stored_rows"] = stored_rows
            summary["stored_errors"] = stored_errors
            if stored_rows + stored_errors != expected:
                raise ValueError(f"Batch balance mismatch: raw={expected}, {summary}")
            Variable.set(WATERMARK, batch["end"])
        return summary

    @task
    def notify(summary):
        logging.info("ETL results: %s", summary)

    load = load_group()
    notify(check_results(load["batch"], load["valid"], load["errors"]))
