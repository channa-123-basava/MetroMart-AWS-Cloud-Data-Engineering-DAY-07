-- AWS Glue Data Catalog / Amazon Athena DDL for MetroMart Day 07 Data Lake
-- Replace <BUCKET_NAME> with your actual S3 bucket name before executing in Athena.

CREATE DATABASE IF NOT EXISTS metromart_curated_db
COMMENT 'MetroMart governed curated analytics database (Day 07)';

CREATE EXTERNAL TABLE IF NOT EXISTS metromart_curated_db.orders (
    order_id          STRING,
    customer_id       STRING,
    product_id        STRING,
    channel           STRING,
    order_timestamp   STRING,
    quantity          INT,
    unit_price        DOUBLE,
    discount          DOUBLE,
    gross_amount      DOUBLE,
    net_amount        DOUBLE,
    order_status      STRING,
    ingestion_time    STRING,
    run_id            STRING,
    row_hash          STRING
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET
LOCATION 's3://metromart-datalake-dev-ap-south-1/curated/orders/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

CREATE EXTERNAL TABLE IF NOT EXISTS metromart_curated_db.payments (
    payment_id        STRING,
    order_id          STRING,
    payment_timestamp STRING,
    payment_amount    DOUBLE,
    payment_status    STRING,
    payment_method    STRING,
    status_priority   INT,
    ingestion_time    STRING,
    run_id            STRING,
    row_hash          STRING
)
PARTITIONED BY (payment_date STRING)
STORED AS PARQUET
LOCATION 's3://metromart-datalake-dev-ap-south-1/curated/payments/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

CREATE EXTERNAL TABLE IF NOT EXISTS metromart_curated_db.inventory_events (
    event_id          STRING,
    product_id        STRING,
    event_timestamp   STRING,
    location_id       STRING,
    stock_change      INT,
    event_type        STRING,
    ingestion_time    STRING,
    run_id            STRING,
    row_hash          STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION 's3://metromart-datalake-dev-ap-south-1/curated/inventory_events/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

CREATE EXTERNAL TABLE IF NOT EXISTS metromart_curated_db.delivery_events (
    event_id          STRING,
    order_id          STRING,
    event_timestamp   STRING,
    delivery_status   STRING,
    location_id       STRING,
    ingestion_time    STRING,
    run_id            STRING,
    row_hash          STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION 's3://metromart-datalake-dev-ap-south-1/curated/delivery_events/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

CREATE EXTERNAL TABLE IF NOT EXISTS metromart_curated_db.stream_events (
    event_id                STRING,
    event_type              STRING,
    event_time              STRING,
    ingestion_time          STRING,
    ingest_lag_seconds      DOUBLE,
    is_late_event           BOOLEAN,
    late_policy             STRING,
    shard_id                STRING,
    sequence_number         STRING,
    run_id                  STRING,
    payload_json            STRING,
    payload_order_id        STRING,
    payload_product_id      STRING,
    payload_amount          DOUBLE,
    payload_channel         STRING,
    payload_city            STRING,
    payload_stock_change    DOUBLE,
    payload_delivery_status STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION 's3://metromart-datalake-dev-ap-south-1/curated/stream_events/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- NOTE: Plaintext customer email is intentionally EXCLUDED from general analytics table.
-- Only masked (email_masked) and salted SHA-256 hashed (email_hash) attributes are exposed.
CREATE EXTERNAL TABLE IF NOT EXISTS metromart_curated_db.customer_master (
    customer_id       STRING,
    city              STRING,
    customer_segment  STRING,
    email_masked      STRING,
    email_hash        STRING,
    ingestion_time    STRING,
    run_id            STRING,
    row_hash          STRING
)
STORED AS PARQUET
LOCATION 's3://metromart-datalake-dev-ap-south-1/curated/customer_master/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Partition registration commands (run after ETL populates new partitions)
MSCK REPAIR TABLE metromart_curated_db.orders;
MSCK REPAIR TABLE metromart_curated_db.payments;
MSCK REPAIR TABLE metromart_curated_db.inventory_events;
MSCK REPAIR TABLE metromart_curated_db.delivery_events;
MSCK REPAIR TABLE metromart_curated_db.stream_events;
