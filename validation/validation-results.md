# Databricks Validation Results

This project was run end to end in Databricks before being uploaded to GitHub.

![Databricks validation results](results.gif)

## Run details

- **Platform:** Databricks Free Edition
- **Compute:** Serverless
- **Notebook:** `databricks-delta-lakehouse-validation-run`
- **Source notebook:** [`notebooks/00_databricks_validation_run.py`](../notebooks/00_databricks_validation_run.py)
- **Executed notebook export:** [`executed-databricks-notebook.html`](executed-databricks-notebook.html)
- **Run completed:** December 21, 2026 at 9:14 PM ET
- **Result:** 9 executable cells succeeded
- **Data:** Synthetic order events only; no employer code or data

The public validation summary intentionally omits the personal email address, workspace URL, and internal notebook identifiers.

## Pipeline executed

1. Wrote 8 synthetic JSON order events to a Unity Catalog Volume.
2. Ingested the events into Bronze with Databricks Auto Loader.
3. Deduplicated CDC events and routed invalid data to quarantine.
4. Merged valid upserts and deletes into the Silver Delta table.
5. Built Gold customer daily order aggregates.
6. Applied Liquid Clustering and optimized Silver and Gold.
7. Ran assertions against the final table counts and revenue.

## Tables created

| Layer | Table | Rows |
| --- | --- | ---: |
| Bronze | `workspace.bronze.order_events` | 8 |
| Silver | `workspace.silver.orders` | 3 |
| Quarantine | `workspace.silver.order_events_quarantine` | 1 |
| Gold | `workspace.gold.customer_daily_orders` | 2 |

## Final notebook output

```json
{
  "run_at_utc": "2026-12-22T02:13:58.096045+00:00",
  "catalog": "workspace",
  "bronze_table": "workspace.bronze.order_events",
  "bronze_rows": 8,
  "silver_table": "workspace.silver.orders",
  "silver_rows": 3,
  "quarantine_table": "workspace.silver.order_events_quarantine",
  "quarantine_rows": 1,
  "gold_table": "workspace.gold.customer_daily_orders",
  "gold_rows": 2,
  "gold_gross_revenue": "438.49",
  "deleted_order_absent": true,
  "invalid_order_quarantined": true
}
```

```text
All Databricks validation checks passed.
```

## Gold result

| Order date | Customer | Orders | Gross revenue |
| --- | --- | ---: | ---: |
| 2026-12-20 | cust-001 | 2 | 189.49 |
| 2026-12-20 | cust-002 | 1 | 249.00 |

## Validation checks

- Auto Loader landed all 8 source events in Bronze.
- CDC processing kept the latest valid version of each order.
- The deleted order `ord-1004` is absent from Silver.
- The invalid order `ord-1005` was quarantined for `negative amount`.
- Silver contains 3 current-state orders.
- Gold contains 2 customer-day aggregates totaling `438.49`.
- Silver and Gold table details confirmed Delta format.
- Liquid Clustering, `OPTIMIZE`, and statistics collection completed on Silver and Gold.
