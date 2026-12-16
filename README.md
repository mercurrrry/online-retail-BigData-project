# Индивидуальный проект (Лабораторная работа №8)

В этой работе я собрал конвейер для обработки данных о покупках из [Online Retail Refined Dataset](https://huggingface.co/datasets/codewithdark/online-retail-refined-dataset).

Генератор читает CSV и отправляет строки в Kafka. Airflow запускает обработку в ClickHouse. Корректные строки идут в таблицу продаж, ошибки — в карантин. По очищенным данным считается выручка по дням и странам.

## Файлы

- [init.sql](init.sql) — создание таблиц и представлений ClickHouse.
- [checks.sql](checks.sql) — проверка данных и замеры производительности запросов.
- [stream_generator.py](stream_generator.py) — отправка данных в Kafka.
- [docker-compose-kafka.yaml](docker-compose-kafka.yaml) — конфигурация Kafka.
- [DAG/](DAG/) — Даги, ожидание сообщений, запуск ETL и обработка новых строк.
- [Схема проекта](images/pipeline_architecture.png) и [отчёт Word](report.docx) со скриншотами и замерами.

Для запуска Airflow и ClickHouse используется [стенд из шаблона лабораторной](https://disk.yandex.ru/d/LByVZjULenLKhQ).
