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

Нужны Git и запущенный Docker с Compose версии 2.20.3 или новее. Для Docker Desktop желательно выделить не менее 4 ГБ памяти. [Шаблон лабораторной работы](https://disk.yandex.ru/d/LByVZjULenLKhQ).

Клонируй репозиторий и перейди в его корень.

```sh
git clone https://github.com/mercurrrry/online-retail-BigData-project.git
cd online-retail-BigData-project
```

Для Airflow используется порт `8080`. Если он занят, создай в корне проекта файл `.env` со строкой `LAB8_AIRFLOW_PORT=18080`. ClickHouse использует порты `8123` и `9000`.

Запусти стенд из корня репозитория.

```sh
docker compose up -d --build --wait --wait-timeout 300
docker compose ps -a
```

При первом запуске Docker скачает образы и соберёт образ Airflow. Сервисы `kafka-init`, `clickhouse-init` и `airflow-init` создадут топик с тремя партициями, применят `init.sql` и подготовят Airflow. Состояние `Exited (0)` у этих трёх сервисов означает, что настройка завершилась успешно. Подключения `click_test` и `kafka_default` уже заданы в Compose.

| Сервис | Адрес | Учебный логин и пароль |
|---|---|---|
| Airflow | [localhost:8080](http://localhost:8080), при смене порта [localhost:18080](http://localhost:18080) | `airflow` / `airflow` |
| ClickHouse | `localhost:8123` (HTTP), `localhost:9000` (TCP) | `admin` / `admin` |
| Kafka | `kafka:9092` внутри Compose | Без пароля |
| PostgreSQL для Airflow | `postgres:5432` внутри Compose, база `airflow` | `airflow` / `airflow` |

Airflow и ClickHouse доступны с машины, на которой запущен Docker.

## Проверка на 50 сообщениях

В Airflow включи сначала `online_retail_incremental_etl_dag`, затем `online_retail_kafka_watcher_dag`. Для генератора нужен Python 3. Скачай CSV и запусти генератор из корня репозитория.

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

После завершения ETL выполни в ClickHouse запрос с колонками `raw_rows`, `clean_rows`, `error_rows` и `mart_rows` из [checks.sql](checks.sql). На пустом стенде ожидаются значения **50, 44, 6 и 44**. Для новых замеров укажи в запросах интервал поступления данных текущего прогона.

`docker compose down` останавливает стенд. Данные сохраняются в томах Docker.
