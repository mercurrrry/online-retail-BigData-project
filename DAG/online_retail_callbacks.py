import logging


def any_message_exists(message):
    return True


def log_consumed_message(message):
    if (message.offset() + 1) % 10000 == 0:
        logging.info(
            "Прочитано из Kafka: partition=%s offset=%s",
            message.partition(),
            message.offset(),
        )


def on_failure_alert(context):
    task_instance = context["task_instance"]
    logging.error(
        "[ALERT] %s.%s failed in run %s",
        task_instance.dag_id,
        task_instance.task_id,
        task_instance.run_id,
    )
