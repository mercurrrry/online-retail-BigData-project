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

## Пробный запуск

На запущенном стенде нужен топик `online_retail_stream` с тремя партициями. Выполни `init.sql` в ClickHouse, положи три файла Airflow в папку `dags` и настрой подключения `kafka_default` и `click_test`. CSV положи в `data/OnlineRetail_Cleaned_from_missing_docuplicate1.csv` рядом с генератором.

После включения обоих DAG можно отправить пробную партию:

```bash
sudo -v
python3 stream_generator.py --limit 50
```
