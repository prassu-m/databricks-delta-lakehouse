# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks validation run: Databricks Delta Lakehouse
# MAGIC
# MAGIC This notebook runs the complete project end to end in Databricks:
# MAGIC Auto Loader Bronze ingestion, CDC deduplication, data quality quarantine,
# MAGIC Delta Lake Silver merge, Gold aggregation, and Liquid Clustering.
# MAGIC
# MAGIC It uses synthetic order events only and writes to demo schemas in the
# MAGIC current Unity Catalog catalog, so it can run in Databricks Free Edition
# MAGIC serverless compute without creating a new catalog.

# COMMAND ----------

import json
import shutil
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

# COMMAND ----------

catalog = spark.sql("SELECT current_catalog() AS catalog").first()["catalog"]
bronze_schema = f"{catalog}.bronze"
silver_schema = f"{catalog}.silver"
gold_schema = f"{catalog}.gold"

bronze_table = f"{bronze_schema}.order_events"
silver_table = f"{silver_schema}.orders"
quarantine_table = f"{silver_schema}.order_events_quarantine"
gold_table = f"{gold_schema}.customer_daily_orders"

landing_volume = f"/Volumes/{catalog}/bronze/landing"
landing_path = f"{landing_volume}/orders"
checkpoint_path = f"/Volumes/{catalog}/bronze/checkpoints/order_events"

print(f"Catalog: {catalog}")
print(f"Landing path: {landing_path}")
print(f"Checkpoint path: {checkpoint_path}")

# COMMAND ----------

for schema in [bronze_schema, silver_schema, gold_schema]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.checkpoints")

# Reset only this demo project's objects so the validation run can be repeated cleanly.
for table in [bronze_table, silver_table, quarantine_table, gold_table]:
    spark.sql(f"DROP TABLE IF EXISTS {table}")

for path in [landing_path, checkpoint_path]:
    shutil.rmtree(path, ignore_errors=True)
    Path(path).mkdir(parents=True, exist_ok=True)

# COMMAND ----------

sample_events = [
    {"order_id": "ord-1001", "customer_id": "cust-001", "operation": "upsert", "status": "created", "amount": 129.99, "order_date": "2026-12-20", "event_timestamp": "2026-12-20T10:00:00Z", "sequence": 1},
    {"order_id": "ord-1001", "customer_id": "cust-001", "operation": "upsert", "status": "completed", "amount": 129.99, "order_date": "2026-12-20", "event_timestamp": "2026-12-20T11:00:00Z", "sequence": 2},
    {"order_id": "ord-1002", "customer_id": "cust-001", "operation": "upsert", "status": "completed", "amount": 59.50, "order_date": "2026-12-20", "event_timestamp": "2026-12-20T12:15:00Z", "sequence": 1},
    {"order_id": "ord-1003", "customer_id": "cust-002", "operation": "upsert", "status": "paid", "amount": 249.00, "order_date": "2026-12-20", "event_timestamp": "2026-12-20T13:00:00Z", "sequence": 1},
    {"order_id": "ord-1003", "customer_id": "cust-002", "operation": "upsert", "status": "completed", "amount": 249.00, "order_date": "2026-12-20", "event_timestamp": "2026-12-20T15:30:00Z", "sequence": 2},
    {"order_id": "ord-1004", "customer_id": "cust-003", "operation": "upsert", "status": "created", "amount": 19.99, "order_date": "2026-12-20", "event_timestamp": "2026-12-20T16:00:00Z", "sequence": 1},
    {"order_id": "ord-1004", "customer_id": "cust-003", "operation": "delete", "status": "cancelled", "amount": 19.99, "order_date": "2026-12-20", "event_timestamp": "2026-12-20T16:05:00Z", "sequence": 2},
    {"order_id": "ord-1005", "customer_id": "cust-004", "operation": "upsert", "status": "completed", "amount": -10.00, "order_date": "2026-12-20", "event_timestamp": "2026-12-20T17:00:00Z", "sequence": 1},
]

sample_file = Path(landing_path) / "sample_order_events.jsonl"
sample_file.write_text(
    "\n".join(json.dumps(event) for event in sample_events) + "\n",
    encoding="utf-8",
)
print(f"Wrote {len(sample_events)} synthetic events to {sample_file}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: Auto Loader ingestion

# COMMAND ----------

raw_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{checkpoint_path}/schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("rescuedDataColumn", "_rescued_data")
    .load(landing_path)
)

bronze_stream = (
    raw_stream.withColumn("amount", F.col("amount").cast("decimal(12,2)"))
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("source_file", F.col("_metadata.file_path"))
)

bronze_query = (
    bronze_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{checkpoint_path}/bronze")
    .trigger(availableNow=True)
    .toTable(bronze_table)
)
bronze_query.awaitTermination()

bronze_count = spark.table(bronze_table).count()
print(f"Bronze rows: {bronze_count}")
display(spark.table(bronze_table).orderBy("event_timestamp", "sequence"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver: CDC deduplication, quarantine, and Delta merge

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE {silver_table} (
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
    window = Window.partitionBy("order_id").orderBy(
        F.col("event_timestamp").desc(),
        F.col("sequence").desc(),
        F.col("ingested_at").desc(),
    )
    latest = (
        batch_df.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    invalid_reason = (
        F.when(F.col("order_id").isNull(), "missing order_id")
        .when(F.col("customer_id").isNull(), "missing customer_id")
        .when(~F.col("operation").isin("upsert", "delete"), "invalid operation")
        .when(
            ~F.col("status").isin(
                "created", "paid", "shipped", "completed", "cancelled"
            ),
            "invalid status",
        )
        .when(F.col("amount").isNull(), "missing amount")
        .when(F.col("amount") < 0, "negative amount")
        .when(F.col("order_date").isNull(), "missing order_date")
        .when(F.col("event_timestamp").isNull(), "missing event_timestamp")
    )

    checked = latest.withColumn("invalid_reason", invalid_reason)
    valid = checked.filter(F.col("invalid_reason").isNull()).drop("invalid_reason")
    quarantine = checked.filter(F.col("invalid_reason").isNotNull())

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


silver_query = (
    spark.readStream.table(bronze_table)
    .writeStream.foreachBatch(merge_micro_batch)
    .option("checkpointLocation", f"{checkpoint_path}/silver")
    .trigger(availableNow=True)
    .start()
)
silver_query.awaitTermination()

silver_count = spark.table(silver_table).count()
quarantine_count = spark.table(quarantine_table).count()
print(f"Silver current-state rows: {silver_count}")
print(f"Quarantined rows: {quarantine_count}")
display(spark.table(silver_table).orderBy("order_id"))
display(spark.table(quarantine_table).select("order_id", "amount", "invalid_reason"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold: customer daily orders

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE {gold_table} (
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
    TBLPROPERTIES (delta.enableChangeDataFeed = true)
    """
)

gold_df = (
    spark.table(silver_table)
    .filter(F.col("status") == "completed")
    .groupBy("order_date", "customer_id")
    .agg(
        F.countDistinct("order_id").alias("order_count"),
        F.round(F.sum("amount"), 2).alias("gross_revenue"),
        F.round(F.avg("amount"), 2).alias("average_order_value"),
        F.max("event_timestamp").alias("last_order_timestamp"),
    )
    .withColumn("updated_at", F.current_timestamp())
)
gold_df.createOrReplaceTempView("gold_updates")

spark.sql(
    f"""
    MERGE INTO {gold_table} AS target
    USING gold_updates AS source
    ON target.order_date = source.order_date
       AND target.customer_id = source.customer_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """
)

gold_count = spark.table(gold_table).count()
gold_revenue = spark.table(gold_table).agg(
    F.sum("gross_revenue").alias("gross_revenue")
).first()["gross_revenue"]
print(f"Gold rows: {gold_count}")
print(f"Gold gross revenue: {gold_revenue}")
display(spark.table(gold_table).orderBy("order_date", "customer_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Liquid Clustering and table validation

# COMMAND ----------

for table in [silver_table, gold_table]:
    spark.sql(f"ALTER TABLE {table} CLUSTER BY (order_date, customer_id)")
    spark.sql(f"OPTIMIZE {table}")
    spark.sql(f"ANALYZE TABLE {table} COMPUTE STATISTICS")

display(spark.sql(f"DESCRIBE DETAIL {silver_table}"))
display(spark.sql(f"DESCRIBE DETAIL {gold_table}"))

# COMMAND ----------

validation_result = {
    "run_at_utc": datetime.now(timezone.utc).isoformat(),
    "catalog": catalog,
    "bronze_table": bronze_table,
    "bronze_rows": bronze_count,
    "silver_table": silver_table,
    "silver_rows": silver_count,
    "quarantine_table": quarantine_table,
    "quarantine_rows": quarantine_count,
    "gold_table": gold_table,
    "gold_rows": gold_count,
    "gold_gross_revenue": str(gold_revenue),
    "deleted_order_absent": spark.table(silver_table)
    .filter(F.col("order_id") == "ord-1004")
    .isEmpty(),
    "invalid_order_quarantined": spark.table(quarantine_table)
    .filter(F.col("order_id") == "ord-1005")
    .count()
    == 1,
}

assert validation_result["bronze_rows"] == 8
assert validation_result["silver_rows"] == 3
assert validation_result["quarantine_rows"] == 1
assert validation_result["gold_rows"] == 2
assert validation_result["gold_gross_revenue"] == "438.49"
assert validation_result["deleted_order_absent"] is True
assert validation_result["invalid_order_quarantined"] is True

print("VALIDATION_RESULT_JSON")
print(json.dumps(validation_result, indent=2))
print("All Databricks validation checks passed.")
