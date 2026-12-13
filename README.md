# Лабораторная работа №8 — Online Retail

В этой работе я собрал конвейер для обработки данных о покупках из [Online Retail Refined Dataset](https://huggingface.co/datasets/codewithdark/online-retail-refined-dataset).

Генератор читает CSV и отправляет строки в Kafka. Airflow запускает обработку в ClickHouse. Корректные строки идут в таблицу продаж, ошибки — в карантин. По очищенным данным считается выручка по дням и странам.

## Файлы

- `init.sql` — создание таблиц и представлений ClickHouse.
- `stream_generator.py` — отправка данных в Kafka.
- `online_retail_kafka_watcher.py` и `online_retail_kafka_callbacks.py` — ожидание сообщений и запуск ETL.
- `online_retail_incremental_etl.py` — обработка новых строк.
- `architecture.puml` — схема проекта.
- `report.pdf` — отчёт со скриншотами и замерами.
