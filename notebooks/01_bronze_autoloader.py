# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingestion with Auto Loader
# MAGIC Incrementally lands JSON order events into an append-only Bronze Delta table.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lakehouse.transformations import add_ingestion_metadata

# COMMAND ----------

dbutils.widgets.text("catalog", "lakehouse_demo")
dbutils.widgets.text(
    "landing_path",
    "/Volumes/lakehouse_demo/bronze/landing/orders",
)
dbutils.widgets.text(
    "checkpoint_path",
    "/Volumes/lakehouse_demo/bronze/checkpoints/order_events",
)

catalog = dbutils.widgets.get("catalog")
landing_path = dbutils.widgets.get("landing_path")
checkpoint_path = dbutils.widgets.get("checkpoint_path")
bronze_table = f"{catalog}.bronze.order_events"

# COMMAND ----------

raw_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{checkpoint_path}/schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("rescuedDataColumn", "_rescued_data")
    .load(landing_path)
)

bronze_stream = add_ingestion_metadata(raw_stream)

query = (
    bronze_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{checkpoint_path}/bronze")
    .trigger(availableNow=True)
    .toTable(bronze_table)
)

query.awaitTermination()
