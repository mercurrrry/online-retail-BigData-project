# Индивидуальный проект (Лабораторная работа №8)

В этой работе я собрал конвейер для обработки данных о покупках из [Online Retail Refined Dataset](https://huggingface.co/datasets/codewithdark/online-retail-refined-dataset).

Генератор читает CSV и отправляет строки в Kafka. Airflow запускает обработку в ClickHouse. Корректные строки идут в таблицу продаж, ошибки — в карантин. По очищенным данным считается выручка по дням и странам.

## Файлы

- [init.sql](init.sql) — создание таблиц и представлений ClickHouse.
- [checks.sql](checks.sql) — проверка данных и замеры производительности запросов.
- [stream_generator.py](stream_generator.py) — отправка данных в Kafka.
- [compose.yaml](compose.yaml) — запуск Kafka, ClickHouse и Airflow.
- [DAG/](DAG/) — ожидание сообщений, запуск ETL и обработка новых строк.
- [Отчёт по лабораторной работе](report.md) — схема, скриншоты и замеры.

## Запуск

Нужны Git и запущенный Docker с Compose версии 2.20.3 или новее. Для Docker Desktop желательно выделить не менее 4 ГБ памяти.

Клонируйте репозиторий и перейдите в его корень.

```sh
git clone https://github.com/mercurrrry/online-retail-BigData-project.git
cd online-retail-BigData-project
```

Docker Compose берёт порт Airflow из файла `.env` в корне репозитория. После клонирования там уже задано `LAB8_AIRFLOW_PORT=18080`. Если этот порт занят, укажите в файле другой свободный порт. ClickHouse использует порты `8123` и `9000`.

Запустите стенд из корня репозитория.

```sh
docker compose up -d --build --wait --wait-timeout 300
docker compose ps -a
```

При первом запуске Docker скачает образы и соберёт образ Airflow. Сервисы `kafka-init`, `clickhouse-init` и `airflow-init` создадут топик с тремя партициями, применят `init.sql` и подготовят Airflow. Состояние `Exited (0)` у этих трёх сервисов означает, что настройка завершилась успешно. Подключения `click_test` и `kafka_default` уже заданы в Compose.

| Сервис | Адрес | Учебный логин и пароль |
|---|---|---|
| Airflow | [http://127.0.0.1:18080/login/](http://127.0.0.1:18080/login/) | `airflow` / `airflow` |
| ClickHouse | `127.0.0.1:8123` (HTTP, DBeaver) | `admin` / `admin` |

Airflow и ClickHouse доступны с машины, на которой запущен Docker.

## Проверка на 50 сообщениях

В Airflow включите сначала `online_retail_incremental_etl_dag`, затем `online_retail_kafka_watcher_dag`.
**Linux и macOS**

```bash
mkdir -p data
curl -fL 'https://huggingface.co/datasets/codewithdark/online-retail-refined-dataset/resolve/main/OnlineRetail_Cleaned_from_missing_docuplicate1.csv' -o data/OnlineRetail_Cleaned_from_missing_docuplicate1.csv
python3 stream_generator.py --limit 50
```

**Windows PowerShell**

```powershell
New-Item -ItemType Directory -Force data
curl.exe -fL 'https://huggingface.co/datasets/codewithdark/online-retail-refined-dataset/resolve/main/OnlineRetail_Cleaned_from_missing_docuplicate1.csv' -o data/OnlineRetail_Cleaned_from_missing_docuplicate1.csv
py -3 stream_generator.py --limit 50
```

На Linux, где Docker запускается через `sudo`, тот же префикс нужен для команды Compose и запуска генератора.

После завершения ETL выполните этот запрос в SQL-редакторе DBeaver.

```sql
SELECT
    (SELECT count() FROM staging.online_retail_raw) AS raw_rows,
    (SELECT count() FROM storage.online_retail_clean) AS clean_rows,
    (SELECT count() FROM staging.online_retail_errors) AS error_rows,
    (SELECT sum(lines) FROM data_marts.online_retail_daily_view) AS mart_rows;
```

Для первой партии на пустом стенде ожидаются значения **50, 44, 6 и 44**. Для новых замеров укажите в запросах интервал поступления данных текущего прогона. [Остальные проверки и замеры](checks.sql).

`docker compose down` останавливает стенд. Данные сохраняются в томах Docker.
