"""Reusable PySpark transformations for the Databricks lakehouse."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

VALID_OPERATIONS = ["upsert", "delete"]
VALID_STATUSES = ["created", "paid", "shipped", "completed", "cancelled"]


def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    """Add audit columns to raw landed events."""
    return (
        df.withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.col("_metadata.file_path"))
    )


def deduplicate_latest(df: DataFrame) -> DataFrame:
    """Keep the newest CDC event for each order in a micro-batch."""
    window = Window.partitionBy("order_id").orderBy(
        F.col("event_timestamp").desc(),
        F.col("sequence").desc(),
        F.col("ingested_at").desc(),
    )
    return (
        df.withColumn("_row_number", F.row_number().over(window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def split_valid_and_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split events into valid records and quarantined records with reasons."""
    invalid_reason = (
        F.when(F.col("order_id").isNull(), "missing order_id")
        .when(F.col("customer_id").isNull(), "missing customer_id")
        .when(~F.col("operation").isin(VALID_OPERATIONS), "invalid operation")
        .when(~F.col("status").isin(VALID_STATUSES), "invalid status")
        .when(F.col("amount").isNull(), "missing amount")
        .when(F.col("amount") < 0, "negative amount")
        .when(F.col("order_date").isNull(), "missing order_date")
        .when(F.col("event_timestamp").isNull(), "missing event_timestamp")
    )

    checked = df.withColumn("invalid_reason", invalid_reason)
    valid = checked.filter(F.col("invalid_reason").isNull()).drop("invalid_reason")
    quarantine = checked.filter(F.col("invalid_reason").isNotNull())
    return valid, quarantine


def customer_daily_orders(df: DataFrame) -> DataFrame:
    """Build Gold daily customer order aggregates from Silver orders."""
    return (
        df.filter(F.col("status") == "completed")
        .groupBy("order_date", "customer_id")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("amount"), 2).alias("gross_revenue"),
            F.round(F.avg("amount"), 2).alias("average_order_value"),
            F.max("event_timestamp").alias("last_order_timestamp"),
        )
        .withColumn("updated_at", F.current_timestamp())
    )
