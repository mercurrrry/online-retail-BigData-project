import logging


def any_message_exists(message):
    return True


def log_consumed_message(message):
    logging.info(
        "Прочитано из Kafka: partition=%s offset=%s",
        message.partition(),
        message.offset(),
    )
