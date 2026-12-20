CREATE DATABASE IF NOT EXISTS staging;

CREATE DATABASE IF NOT EXISTS storage;

CREATE DATABASE IF NOT EXISTS data_marts;

-- Сырой слой и прием данных из Kafka
CREATE TABLE IF NOT EXISTS staging.online_retail_raw
(
    InvoiceNo Nullable(String),
    StockCode Nullable(String),
    Description Nullable(String),
    InvoiceDate Nullable(String),
    InvoiceMonth Nullable(String),
    DayOfWeek Nullable(String),
    Quantity Nullable(String),
    UnitPrice Nullable(String),
    CustomerID Nullable(String),
    Country Nullable(String),
    TotalPrice Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _topic, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

CREATE TABLE IF NOT EXISTS staging.online_retail_queue
(
    InvoiceNo Nullable(String),
    StockCode Nullable(String),
    Description Nullable(String),
    InvoiceDate Nullable(String),
    InvoiceMonth Nullable(String),
    DayOfWeek Nullable(String),
    Quantity Nullable(String),
    UnitPrice Nullable(String),
    CustomerID Nullable(String),
    Country Nullable(String),
    TotalPrice Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'online_retail_stream',
    kafka_group_name = 'clickhouse_online_retail_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_online_retail_kafka
TO staging.online_retail_raw
AS
SELECT
    InvoiceNo,
    StockCode,
    Description,
    InvoiceDate,
    InvoiceMonth,
    DayOfWeek,
    Quantity,
    UnitPrice,
    CustomerID,
    Country,
    TotalPrice,
    toTimeZone(_timestamp_ms, 'Europe/Moscow') AS _message_timestamp,
    _topic,
    _partition,
    _offset,
    nullIf(_error, '') AS _error,
    nullIf(_raw_message, '') AS _raw_message
FROM staging.online_retail_queue;

-- Таблица отклонённых записей и представления для двух веток ETL
CREATE TABLE IF NOT EXISTS staging.online_retail_errors
(
    InvoiceNo Nullable(String),
    StockCode Nullable(String),
    Description Nullable(String),
    InvoiceDate Nullable(String),
    InvoiceMonth Nullable(String),
    DayOfWeek Nullable(String),
    Quantity Nullable(String),
    UnitPrice Nullable(String),
    CustomerID Nullable(String),
    Country Nullable(String),
    TotalPrice Nullable(String),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(raw_record_inserted_at)
ORDER BY (raw_record_inserted_at, _topic, _partition, _offset);

CREATE OR REPLACE VIEW staging.online_retail_valid_view AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    '^[+]?(0*[0-9]{1,6}([.][0-9]{0,3}0*)?|[.][0-9]{1,3}0*)$' AS money_pattern,
    batch_rows AS
    (
        SELECT *
        FROM staging.online_retail_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    ),
    parsed_rows AS
    (
        SELECT
            *,
            extractGroups(
                trimBoth(ifNull(InvoiceDate, '')),
                '^([0-9]{1,2})[-/]([0-9]{1,2})[-/]([0-9]{4}) +([0-9]{1,2}):([0-9]{2})$'
            ) AS date_parts,
            concat(
                date_parts[3], '-', leftPad(date_parts[2], 2, '0'), '-',
                leftPad(date_parts[1], 2, '0'), ' ',
                leftPad(date_parts[4], 2, '0'), ':', date_parts[5], ':00'
            ) AS normalized_invoice_date,
            toDateTimeOrNull(normalized_invoice_date, 'UTC') AS parsed_invoice_date,
            ifNull(
                toString(parsed_invoice_date, 'UTC') = normalized_invoice_date,
                0
            ) AS invoice_date_is_valid,
            trimBoth(ifNull(Quantity, '')) AS quantity_text,
            trimBoth(ifNull(UnitPrice, '')) AS unit_price_text,
            trimBoth(ifNull(TotalPrice, '')) AS total_price_text,
            if(
                match(quantity_text, '^[+]?0*[0-9]{1,10}$'),
                nullIf(accurateCastOrNull(toUInt64OrNull(quantity_text), 'UInt32'), 0),
                NULL
            ) AS parsed_quantity,
            if(
                match(unit_price_text, money_pattern),
                toDecimal32OrNull(unit_price_text, 3),
                NULL
            ) AS parsed_unit_price,
            if(
                match(total_price_text, money_pattern),
                toDecimal32OrNull(total_price_text, 3),
                NULL
            ) AS parsed_total_price
        FROM batch_rows
    )
SELECT
    trimBoth(ifNull(InvoiceNo, '')) AS invoice_no,
    trimBoth(ifNull(StockCode, '')) AS stock_code,
    ifNull(Description, '') AS description,
    assumeNotNull(parsed_invoice_date) AS event_time,
    assumeNotNull(parsed_quantity) AS quantity,
    assumeNotNull(parsed_unit_price) AS unit_price,
    trimBoth(ifNull(CustomerID, '')) AS customer_id,
    trimBoth(ifNull(Country, '')) AS country,
    assumeNotNull(parsed_total_price) AS total_price,
    _topic,
    _partition,
    _offset,
    record_inserted_at AS raw_record_inserted_at
FROM parsed_rows
WHERE NOT (
    _error IS NOT NULL
    OR invoice_date_is_valid = 0
    OR empty(trimBoth(ifNull(InvoiceNo, '')))
    OR empty(trimBoth(ifNull(StockCode, '')))
    OR empty(trimBoth(ifNull(CustomerID, '')))
    OR empty(trimBoth(ifNull(Country, '')))
    OR parsed_quantity IS NULL
    OR parsed_unit_price IS NULL
    OR parsed_total_price IS NULL
);

CREATE OR REPLACE VIEW staging.online_retail_errors_view AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    '^[+]?(0*[0-9]{1,6}([.][0-9]{0,3}0*)?|[.][0-9]{1,3}0*)$' AS money_pattern,
    batch_rows AS
    (
        SELECT *
        FROM staging.online_retail_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    ),
    parsed_rows AS
    (
        SELECT
            *,
            extractGroups(
                trimBoth(ifNull(InvoiceDate, '')),
                '^([0-9]{1,2})[-/]([0-9]{1,2})[-/]([0-9]{4}) +([0-9]{1,2}):([0-9]{2})$'
            ) AS date_parts,
            concat(
                date_parts[3], '-', leftPad(date_parts[2], 2, '0'), '-',
                leftPad(date_parts[1], 2, '0'), ' ',
                leftPad(date_parts[4], 2, '0'), ':', date_parts[5], ':00'
            ) AS normalized_invoice_date,
            toDateTimeOrNull(normalized_invoice_date, 'UTC') AS parsed_invoice_date,
            ifNull(
                toString(parsed_invoice_date, 'UTC') = normalized_invoice_date,
                0
            ) AS invoice_date_is_valid,
            trimBoth(ifNull(Quantity, '')) AS quantity_text,
            trimBoth(ifNull(UnitPrice, '')) AS unit_price_text,
            trimBoth(ifNull(TotalPrice, '')) AS total_price_text,
            if(
                match(quantity_text, '^[+]?0*[0-9]{1,10}$'),
                nullIf(accurateCastOrNull(toUInt64OrNull(quantity_text), 'UInt32'), 0),
                NULL
            ) AS parsed_quantity,
            if(
                match(unit_price_text, money_pattern),
                toDecimal32OrNull(unit_price_text, 3),
                NULL
            ) AS parsed_unit_price,
            if(
                match(total_price_text, money_pattern),
                toDecimal32OrNull(total_price_text, 3),
                NULL
            ) AS parsed_total_price
        FROM batch_rows
    )
SELECT
    InvoiceNo,
    StockCode,
    Description,
    InvoiceDate,
    InvoiceMonth,
    DayOfWeek,
    Quantity,
    UnitPrice,
    CustomerID,
    Country,
    TotalPrice,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message,
    record_inserted_at AS raw_record_inserted_at,
    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        invoice_date_is_valid = 0, 'invalid_invoice_date',
        empty(trimBoth(ifNull(InvoiceNo, ''))), 'missing_invoice_no',
        empty(trimBoth(ifNull(StockCode, ''))), 'missing_stock_code',
        empty(trimBoth(ifNull(CustomerID, ''))), 'missing_customer_id',
        empty(trimBoth(ifNull(Country, ''))), 'missing_country',
        parsed_quantity IS NULL, 'invalid_quantity',
        parsed_unit_price IS NULL, 'invalid_unit_price',
        parsed_total_price IS NULL, 'invalid_total_price',
        ''
    ) AS error_reason
FROM parsed_rows
WHERE error_reason != '';

-- Типизированное хранение, индексы и проекция
CREATE TABLE IF NOT EXISTS storage.online_retail_clean
(
    invoice_no String,
    stock_code String,
    description String,
    event_time DateTime('UTC'),
    quantity UInt32,
    unit_price Decimal(9, 3),
    customer_id String,
    country LowCardinality(String),
    total_price Decimal(9, 3),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
        DEFAULT now64(3, 'Europe/Moscow'),

    INDEX idx_quantity quantity TYPE minmax GRANULARITY 1,
    INDEX idx_raw_record_inserted_at raw_record_inserted_at
        TYPE minmax GRANULARITY 1,

    PROJECTION p_daily_country
    (
        SELECT
            toDate(event_time) AS sale_date,
            country,
            count() AS line_count,
            sum(quantity) AS units_sold,
            sum(total_price) AS revenue
        GROUP BY sale_date, country
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (country, event_time, stock_code);

-- Дневная витрина продаж по странам
CREATE TABLE IF NOT EXISTS data_marts.online_retail_daily
(
    sale_date Date,
    country LowCardinality(String),
    line_count AggregateFunction(count),
    units_sold AggregateFunction(sum, UInt32),
    revenue AggregateFunction(sum, Decimal(9, 3)),
    avg_line_total AggregateFunction(avg, Decimal(9, 3)),
    min_line_total AggregateFunction(min, Decimal(9, 3)),
    max_line_total AggregateFunction(max, Decimal(9, 3)),
    p95_line_total AggregateFunction(quantileTDigest(0.95), Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(sale_date)
ORDER BY (country, sale_date);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_online_retail_daily
TO data_marts.online_retail_daily
AS
SELECT
    toDate(event_time) AS sale_date,
    country,
    countState() AS line_count,
    sumState(quantity) AS units_sold,
    sumState(total_price) AS revenue,
    avgState(total_price) AS avg_line_total,
    minState(total_price) AS min_line_total,
    maxState(total_price) AS max_line_total,
    quantileTDigestState(0.95)(toFloat64(total_price)) AS p95_line_total
FROM storage.online_retail_clean
GROUP BY sale_date, country;

CREATE VIEW IF NOT EXISTS data_marts.online_retail_daily_view AS
SELECT
    sale_date,
    country,
    countMerge(line_count) AS lines,
    sumMerge(units_sold) AS units,
    sumMerge(revenue) AS total_revenue,
    avgMerge(avg_line_total) AS avg_line_amount,
    minMerge(min_line_total) AS min_line_amount,
    maxMerge(max_line_total) AS max_line_amount,
    quantileTDigestMerge(0.95)(p95_line_total) AS p95_line_amount
FROM data_marts.online_retail_daily
GROUP BY sale_date, country;
