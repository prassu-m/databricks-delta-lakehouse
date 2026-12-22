-- Unity Catalog setup for the Databricks Delta Lakehouse demo.
-- Replace lakehouse_demo with the catalog name used in your workspace.

CREATE CATALOG IF NOT EXISTS lakehouse_demo;

CREATE SCHEMA IF NOT EXISTS lakehouse_demo.bronze;
CREATE SCHEMA IF NOT EXISTS lakehouse_demo.silver;
CREATE SCHEMA IF NOT EXISTS lakehouse_demo.gold;

CREATE VOLUME IF NOT EXISTS lakehouse_demo.bronze.landing;
CREATE VOLUME IF NOT EXISTS lakehouse_demo.bronze.checkpoints;

CREATE TABLE IF NOT EXISTS lakehouse_demo.silver.orders (
    order_id STRING,
    customer_id STRING,
    status STRING,
    amount DECIMAL(12, 2),
    order_date DATE,
    event_timestamp TIMESTAMP,
    sequence BIGINT,
    ingested_at TIMESTAMP,
    source_file STRING
)
USING DELTA
CLUSTER BY (order_date, customer_id)
TBLPROPERTIES (delta.enableChangeDataFeed = true);

CREATE TABLE IF NOT EXISTS lakehouse_demo.gold.customer_daily_orders (
    order_date DATE,
    customer_id STRING,
    order_count BIGINT,
    gross_revenue DECIMAL(14, 2),
    average_order_value DECIMAL(12, 2),
    last_order_timestamp TIMESTAMP,
    updated_at TIMESTAMP
)
USING DELTA
CLUSTER BY (order_date, customer_id)
TBLPROPERTIES (delta.enableChangeDataFeed = true);
