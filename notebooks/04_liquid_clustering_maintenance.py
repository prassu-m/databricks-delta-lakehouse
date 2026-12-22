# Databricks notebook source
# MAGIC %md
# MAGIC # Liquid Clustering maintenance
# MAGIC Keeps Silver and Gold clustered by the columns used most often in filters
# MAGIC and joins, then optimizes and refreshes table statistics.

# COMMAND ----------

dbutils.widgets.text("catalog", "lakehouse_demo")
catalog = dbutils.widgets.get("catalog")

tables = [
    f"{catalog}.silver.orders",
    f"{catalog}.gold.customer_daily_orders",
]

for table in tables:
    spark.sql(f"ALTER TABLE {table} CLUSTER BY (order_date, customer_id)")
    spark.sql(f"OPTIMIZE {table}")
    spark.sql(f"ANALYZE TABLE {table} COMPUTE STATISTICS")

# Vacuum is intentionally separated from routine optimization. Review the
# retention requirement before running it in a production workspace.
# spark.sql(f"VACUUM {catalog}.silver.orders RETAIN 168 HOURS")
# spark.sql(f"VACUUM {catalog}.gold.customer_daily_orders RETAIN 168 HOURS")
