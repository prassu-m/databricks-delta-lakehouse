# Databricks notebook source
# MAGIC %md
# MAGIC # Silver CDC merge
# MAGIC Deduplicates order events, quarantines invalid records, and merges valid
# MAGIC upserts and deletes into the current-state Silver Delta table.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lakehouse.transformations import deduplicate_latest, split_valid_and_quarantine

# COMMAND ----------

dbutils.widgets.text("catalog", "lakehouse_demo")
dbutils.widgets.text(
    "checkpoint_path",
    "/Volumes/lakehouse_demo/bronze/checkpoints/order_events",
)

catalog = dbutils.widgets.get("catalog")
checkpoint_path = dbutils.widgets.get("checkpoint_path")
bronze_table = f"{catalog}.bronze.order_events"
silver_table = f"{catalog}.silver.orders"
quarantine_table = f"{catalog}.silver.order_events_quarantine"

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {silver_table} (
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
    TBLPROPERTIES (delta.enableChangeDataFeed = true)
    """
)


def merge_micro_batch(batch_df, batch_id):
    latest = deduplicate_latest(batch_df)
    valid, quarantine = split_valid_and_quarantine(latest)

    if not quarantine.isEmpty():
        quarantine.write.format("delta").mode("append").saveAsTable(quarantine_table)

    if valid.isEmpty():
        return

    valid.createOrReplaceTempView("silver_updates")
    spark.sql(
        f"""
        MERGE INTO {silver_table} AS target
        USING silver_updates AS source
        ON target.order_id = source.order_id
        WHEN MATCHED AND source.operation = 'delete' THEN DELETE
        WHEN MATCHED AND source.event_timestamp >= target.event_timestamp THEN
            UPDATE SET
                customer_id = source.customer_id,
                status = source.status,
                amount = source.amount,
                order_date = source.order_date,
                event_timestamp = source.event_timestamp,
                sequence = source.sequence,
                ingested_at = source.ingested_at,
                source_file = source.source_file
        WHEN NOT MATCHED AND source.operation = 'upsert' THEN
            INSERT (
                order_id, customer_id, status, amount, order_date,
                event_timestamp, sequence, ingested_at, source_file
            )
            VALUES (
                source.order_id, source.customer_id, source.status, source.amount,
                source.order_date, source.event_timestamp, source.sequence,
                source.ingested_at, source.source_file
            )
        """
    )


# COMMAND ----------

query = (
    spark.readStream.table(bronze_table)
    .writeStream.foreachBatch(merge_micro_batch)
    .option("checkpointLocation", f"{checkpoint_path}/silver")
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()
