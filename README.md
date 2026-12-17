# Индивидуальный проект (Лабораторная работа №8)

В этой работе я собрал конвейер для обработки данных о покупках из [Online Retail Refined Dataset](https://huggingface.co/datasets/codewithdark/online-retail-refined-dataset).

Генератор читает CSV и отправляет строки в Kafka. Airflow запускает обработку в ClickHouse. Корректные строки идут в таблицу продаж, ошибки — в карантин. По очищенным данным считается выручка по дням и странам.

## Файлы

- [init.sql](init.sql) — создание таблиц и представлений ClickHouse.
- [checks.sql](checks.sql) — проверка данных и замеры производительности запросов.
- [stream_generator.py](stream_generator.py) — отправка данных в Kafka.
- [compose.yaml](compose.yaml) — запуск Kafka, ClickHouse и Airflow.
- [DAG/](DAG/) — Даги, ожидание сообщений, запуск ETL и обработка новых строк.
- [Схема проекта](images/pipeline_architecture.png) и [отчёт Word](report.docx) со скриншотами и замерами.

## Запуск

Сборка сделана на основе [шаблона лабораторной](https://disk.yandex.ru/d/LByVZjULenLKhQ). Нужен Docker с Compose версии 2.20.3 или новее. Для Docker Desktop желательно выделить не менее 4 ГБ памяти.

```bash
git clone https://github.com/mercurrrry/online-retail-BigData-project.git
cd online-retail-BigData-project
docker compose up -d --build --wait --wait-timeout 300
```

При запуске создаётся топик `online_retail_stream` с тремя партициями, выполняется `init.sql` и инициализируется Airflow. Подключения `click_test` и `kafka_default` уже заданы в Compose.

| Сервис | Адрес | Учебный логин и пароль |
|---|---|---|
| Airflow | http://localhost:8080 | `airflow` / `airflow` |
| ClickHouse | `localhost:8123` (HTTP), `localhost:9000` (TCP) | `admin` / `admin` |
| Kafka | `kafka:9092` внутри Compose | Без пароля |
| PostgreSQL для Airflow | `postgres:5432` внутри Compose, база `airflow` | `airflow` / `airflow` |

Airflow и ClickHouse доступны с машины, на которой запущен Docker.

Если порт `8080` занят, добавь в файл `.env` строку `LAB8_AIRFLOW_PORT=18080` и открой Airflow по адресу http://localhost:18080.

## Проверка на 50 сообщениях

В Airflow включи сначала `online_retail_incremental_etl_dag`, затем `online_retail_kafka_watcher_dag`. Для генератора нужны Python 3 и CSV датасета.

```bash
mkdir -p data
curl -fL 'https://huggingface.co/datasets/codewithdark/online-retail-refined-dataset/resolve/main/OnlineRetail_Cleaned_from_missing_docuplicate1.csv' -o data/OnlineRetail_Cleaned_from_missing_docuplicate1.csv
python3 stream_generator.py --limit 50
```

В Windows PowerShell команды выше выполняются с `New-Item -ItemType Directory -Force data`, `curl.exe` и `py -3` вместо `mkdir -p`, `curl` и `python3`. На Linux, где Docker запускается через `sudo`, тот же префикс нужен для команды Compose и запуска генератора.

После завершения ETL итоговый запрос из `checks.sql` покажет баланс. На пустом стенде первая партия даёт 50 сырых строк, 44 корректные и 6 отклонённых. В запросах с параметрами времени для новых замеров используется интервал поступления данных текущего прогона.

`docker compose down` останавливает стенд. Данные сохраняются в томах Docker.
