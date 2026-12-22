# Databricks notebook source
# MAGIC %md
# MAGIC # Gold customer daily orders
# MAGIC Builds business-ready daily customer aggregates from Silver orders.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from lakehouse.transformations import customer_daily_orders

# COMMAND ----------

dbutils.widgets.text("catalog", "lakehouse_demo")
catalog = dbutils.widgets.get("catalog")
silver_table = f"{catalog}.silver.orders"
gold_table = f"{catalog}.gold.customer_daily_orders"

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {gold_table} (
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

gold_df = customer_daily_orders(spark.table(silver_table))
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
