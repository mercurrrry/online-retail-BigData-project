-- ЛР №8. Проверки после выполнения init.sql и поступления данных.
-- Запускайте запросы отдельно через Ctrl+Enter или в режиме выполнения SQL-скрипта.

SELECT version();

SHOW DATABASES;

SHOW TABLES FROM staging LIKE '%online_retail%';

SELECT count() AS error_rows
FROM staging.online_retail_errors;

SHOW CREATE TABLE storage.online_retail_clean;

SHOW TABLES FROM data_marts LIKE '%online_retail%';

SELECT *
FROM data_marts.online_retail_daily_view
ORDER BY sale_date, country
LIMIT 20;

SELECT
    _partition,
    count() AS raw_rows,
    countIf(_error IS NOT NULL) AS broken_json_rows,
    countIf(_error IS NULL AND Quantity = '-1') AS business_error_rows
FROM staging.online_retail_raw
WHERE _topic = 'online_retail_stream'
GROUP BY _partition
ORDER BY _partition;

SELECT currentUser();

SELECT
    error_reason,
    count() AS rows,
    any(InvoiceDate) AS example_invoice_date
FROM staging.online_retail_errors
GROUP BY error_reason
ORDER BY rows DESC;

-- Строгая проверка даты по той же схеме, что и в представлениях.
WITH
    extractGroups(
        trimBoth(ifNull(InvoiceDate, '')),
        '^([0-9]{1,2})[-/]([0-9]{1,2})[-/]([0-9]{4}) +([0-9]{1,2}):([0-9]{2})$'
    ) AS parts,
    concat(
        parts[3], '-', leftPad(parts[2], 2, '0'), '-',
        leftPad(parts[1], 2, '0'), ' ',
        leftPad(parts[4], 2, '0'), ':', parts[5], ':00'
    ) AS normalized_invoice_date,
    toDateTimeOrNull(normalized_invoice_date, 'UTC') AS parsed_invoice_date,
    ifNull(toString(parsed_invoice_date, 'UTC') = normalized_invoice_date, 0) AS invoice_date_is_valid
SELECT
    count() AS rows_without_json_errors,
    countIf(invoice_date_is_valid) AS valid_dates,
    countIf(invoice_date_is_valid = 0) AS invalid_dates
FROM staging.online_retail_raw
WHERE _topic = 'online_retail_stream' AND _error IS NULL;

-- Окно охватывает нагрузочный и заключительный прогоны 13–14 декабря 2026 года.
SELECT 'valid' AS result, count() AS rows
FROM staging.online_retail_valid_view(
    inserted_at_start = '2026-12-13 00:00:00.000',
    inserted_at_end = '2026-12-15 00:00:00.000'
)
UNION ALL
SELECT error_reason AS result, count() AS rows
FROM staging.online_retail_errors_view(
    inserted_at_start = '2026-12-13 00:00:00.000',
    inserted_at_end = '2026-12-15 00:00:00.000'
)
GROUP BY error_reason;

SELECT
    sum(lines) AS rows_in_mart,
    sum(total_revenue) AS revenue_in_mart
FROM data_marts.online_retail_daily_view;

SELECT count() AS rows_in_storage, sum(total_price) AS revenue_in_storage
FROM storage.online_retail_clean;

SELECT
    (SELECT count() FROM staging.online_retail_raw) AS raw_rows,
    (SELECT count() FROM storage.online_retail_clean) AS clean_rows,
    (SELECT count() FROM staging.online_retail_errors) AS error_rows,
    (SELECT sum(lines) FROM data_marts.online_retail_daily_view) AS mart_rows;

EXPLAIN indexes = 1
SELECT count()
FROM storage.online_retail_clean
WHERE quantity > 48
SETTINGS optimize_use_projections = 0, use_skip_indexes = 1;

SELECT
    error_reason,
    count() AS error_rows
FROM staging.online_retail_errors
GROUP BY error_reason
ORDER BY error_rows DESC;

SELECT
    (SELECT count() FROM staging.online_retail_raw) AS raw_rows,
    (SELECT count() FROM storage.online_retail_clean) AS clean_rows,
    (SELECT count() FROM staging.online_retail_errors) AS error_rows,
    (SELECT sum(lines) FROM data_marts.online_retail_daily_view) AS mart_rows,
    (SELECT sum(total_price) FROM storage.online_retail_clean) AS storage_revenue,
    (SELECT sum(total_revenue) FROM data_marts.online_retail_daily_view) AS mart_revenue;

-- §6.1. Проверка skip-индекса на нагрузочной партии.
-- Сравните последнюю строку Granules в планах. Слияние частей меняет число гранул.
EXPLAIN indexes = 1
SELECT count()
FROM storage.online_retail_clean
WHERE quantity > 1500
SETTINGS optimize_use_projections = 0, use_skip_indexes = 0;

EXPLAIN indexes = 1
SELECT count()
FROM storage.online_retail_clean
WHERE quantity > 1500
SETTINGS optimize_use_projections = 0, use_skip_indexes = 1;

-- План агрегирования с проекцией p_daily_country.
EXPLAIN indexes = 1
SELECT
    toDate(event_time) AS sale_date,
    country,
    count() AS line_count,
    sum(quantity) AS units_sold,
    sum(total_price) AS revenue
FROM storage.online_retail_clean
GROUP BY sale_date, country
ORDER BY sale_date, country
SETTINGS optimize_use_projections = 1;

-- Четыре варианта дневной сводки на одном наборе. Окно staging должно покрывать всю измеряемую партию.
SELECT
    toDate(event_time) AS sale_date,
    country,
    count() AS line_count,
    sum(quantity) AS units_sold,
    sum(total_price) AS revenue
FROM staging.online_retail_valid_view(
    inserted_at_start = '2026-12-13 00:00:00.000',
    inserted_at_end = '2026-12-15 00:00:00.000'
)
GROUP BY sale_date, country
ORDER BY sale_date, country
SETTINGS use_query_cache = 0, log_comment = 'lab8_check_staging';

SELECT
    toDate(event_time) AS sale_date,
    country,
    count() AS line_count,
    sum(quantity) AS units_sold,
    sum(total_price) AS revenue
FROM storage.online_retail_clean
GROUP BY sale_date, country
ORDER BY sale_date, country
SETTINGS use_query_cache = 0, optimize_use_projections = 0, use_skip_indexes = 0, log_comment = 'lab8_check_storage_off';

SELECT
    toDate(event_time) AS sale_date,
    country,
    count() AS line_count,
    sum(quantity) AS units_sold,
    sum(total_price) AS revenue
FROM storage.online_retail_clean
GROUP BY sale_date, country
ORDER BY sale_date, country
SETTINGS use_query_cache = 0, optimize_use_projections = 1, use_skip_indexes = 1, log_comment = 'lab8_check_storage_on';

SELECT sale_date, country, lines AS line_count, units AS units_sold, total_revenue AS revenue
FROM data_marts.online_retail_daily_view
ORDER BY sale_date, country
SETTINGS use_query_cache = 0, log_comment = 'lab8_check_mart';

-- Выполните после появления результатов в системном журнале.
SELECT
    log_comment,
    query_duration_ms,
    read_rows,
    read_bytes
FROM system.query_log
WHERE type = 'QueryFinish'
  AND log_comment IN ('lab8_check_staging', 'lab8_check_storage_off', 'lab8_check_storage_on', 'lab8_check_mart')
ORDER BY event_time_microseconds DESC
LIMIT 12;
