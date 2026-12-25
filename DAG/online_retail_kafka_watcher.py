from datetime import datetime

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor


with DAG(
    dag_id="online_retail_kafka_watcher_dag",
    start_date=datetime(2026, 12, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    is_paused_upon_creation=True,
) as dag:
    wait_for_signal = AwaitMessageSensor(
        task_id="wait_for_signal",
        kafka_config_id="kafka_default",
        topics=["online_retail_stream"],
        apply_function="online_retail_callbacks.any_message_exists",
        poll_timeout=5,
        poll_interval=10,
        commit_offset=False,
    )

    drain_queue = ConsumeFromTopicOperator(
        task_id="drain_message_batch",
        kafka_config_id="kafka_default",
        topics=["online_retail_stream"],
        apply_function="online_retail_callbacks.log_consumed_message",
        commit_cadence="end_of_operator",
        max_messages=600000,
        max_batch_size=10000,
        poll_timeout=10,
    )

    trigger_etl = TriggerDagRunOperator(
        task_id="run_target_etl",
        trigger_dag_id="online_retail_incremental_etl_dag",
        wait_for_completion=True,
        poke_interval=10,
        deferrable=True,
    )

    wait_for_signal >> drain_queue >> trigger_etl
