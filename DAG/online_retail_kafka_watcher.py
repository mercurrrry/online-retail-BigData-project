import logging
from datetime import datetime

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor


def any_message_exists(message):
    return True


def log_consumed_message(message):
    logging.info(
        "Прочитано из Kafka: partition=%s offset=%s",
        message.partition(),
        message.offset(),
    )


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
        apply_function="online_retail_kafka_watcher.any_message_exists",
    )

    drain_queue = ConsumeFromTopicOperator(
        task_id="drain_message_batch",
        kafka_config_id="kafka_default",
        topics=["online_retail_stream"],
        apply_function="online_retail_kafka_watcher.log_consumed_message",
        commit_cadence="end_of_operator",
        max_messages=50,
        max_batch_size=50,
        poll_timeout=1.0,
    )

    trigger_etl = TriggerDagRunOperator(
        task_id="run_target_etl",
        trigger_dag_id="online_retail_incremental_etl_dag",
        wait_for_completion=True,
        poke_interval=10,
        deferrable=True,
    )

    wait_for_signal >> drain_queue >> trigger_etl
