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

Адрес Airflow и ClickHouse задаётся в `.env` в корне проекта. При локальном запуске оставьте `LAB8_BIND_IP=127.0.0.1`. Если Docker запущен в Ubuntu VM, выполните в ней `ip -br -4 addr` и укажите в `LAB8_BIND_IP` адрес виртуалки, доступный с компьютера, где открыт браузер и DBeaver. Порт Airflow задаётся через `LAB8_AIRFLOW_PORT` (по умолчанию `18080`).

Запустите стенд из корня репозитория.

```sh
docker compose up -d --build --wait --wait-timeout 600
docker compose ps -a
```

При первом запуске Docker скачает образы и соберёт образ Airflow. Сервисы `kafka-init`, `clickhouse-init` и `airflow-init` создадут топик с тремя партициями, применят `init.sql` и подготовят Airflow. Состояние `Exited (0)` у этих трёх сервисов означает, что настройка завершилась успешно. Подключения `click_test` и `kafka_default` уже заданы в Compose.

| Сервис | Адрес | Учебный логин и пароль |
|---|---|---|
| Airflow | [http://127.0.0.1:18080/login/](http://127.0.0.1:18080/login/) | `airflow` / `airflow` |
| ClickHouse | `127.0.0.1:8123` (HTTP, DBeaver) | `admin` / `admin` |

При запуске в VM подставьте её IP вместо `127.0.0.1` в обоих адресах. Если Docker требует прав администратора в Ubuntu, запускайте команды Docker и генератор через `sudo`.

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

После завершения ETL выполните запрос в SQL-редакторе DBeaver.

```sql
SELECT
    (SELECT count() FROM staging.online_retail_raw) AS raw_rows,
    (SELECT count() FROM storage.online_retail_clean) AS clean_rows,
    (SELECT count() FROM staging.online_retail_errors) AS error_rows,
    (SELECT sum(lines) FROM data_marts.online_retail_daily_view) AS mart_rows;
```

Для первой партии на пустом стенде ожидаются значения **50, 44, 6 и 44**. Для новых замеров укажите в запросах интервал поступления данных текущего прогона. [Остальные проверки и замеры](checks.sql).

## Проверка на всём CSV

На пустом стенде включите оба DAG и запустите генератор без `--limit`. На Ubuntu используйте `python3 stream_generator.py`, а в PowerShell — `py -3 stream_generator.py`. Генератор отправляет строки пачками по 1 000 без задержек и сообщает, если продюсер возвращает ошибку доставки. После завершения ETL выполните запрос сверки выше и группировку по `error_reason` из [checks.sql](checks.sql).

Для уже использованного стенда остановите старый проект командой `docker compose down` и поднимите текущую версию с новым именем проекта, например `docker compose -p lab8-check up -d --build --wait --wait-timeout 600`. В таком случае добавьте аргумент `--project-name lab8-check` и к запуску генератора. Старые данные останутся в прежних томах, а новый проект применит актуальный `init.sql` к пустой базе.

`docker compose down` останавливает стенд. Для проекта с заданным именем используйте `docker compose -p lab8-check down`. Данные сохраняются в томах Docker.
