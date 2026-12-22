# Databricks Delta Lakehouse

A portfolio data engineering project that builds a governed medallion lakehouse on Databricks with Delta Lake, PySpark, Auto Loader, Unity Catalog, CDC merges, data quality quarantine, and Liquid Clustering.

The project uses synthetic order events only. It does not contain employer code, employer data, credentials, or production table names.

## Databricks validation run

This project was run end to end in **Databricks Free Edition on serverless compute** before being uploaded to GitHub. All 9 executable notebook cells succeeded, producing 8 Bronze rows, 3 Silver rows, 1 quarantined row, and 2 Gold rows totaling 438.49 in gross revenue.

![Databricks validation results](validation/results.gif)

- [Validation results](validation/validation-results.md)
- [Executed Databricks notebook export](validation/executed-databricks-notebook.html)
- [Runnable validation notebook](notebooks/00_databricks_validation_run.py)

## Architecture

![Databricks Delta Lakehouse architecture](docs/architecture.gif)

The project ingests synthetic order events into a Unity Catalog Volume, loads them into Bronze with Auto Loader, deduplicates CDC events, quarantines invalid records, merges valid upserts and deletes into Silver, and builds customer daily aggregates in Gold. Unity Catalog governs the catalog, schemas, volumes, and Delta tables.

## What this project demonstrates

- Incremental file ingestion with Databricks Auto Loader (`cloudFiles`)
- Bronze, Silver, and Gold medallion layers in Unity Catalog
- Delta Lake `MERGE INTO` for CDC upserts and deletes
- Latest-record deduplication with PySpark window functions
- Data quality validation with invalid records routed to quarantine
- Liquid Clustering instead of rigid partitioning for query-driven table layout
- Change Data Feed enabled on curated Delta tables
- Databricks Asset Bundles configuration for a multi-task Workflow
- Local unit tests for the CDC and validation rules

## Repository structure

```text
.
├── data/
│   └── sample_order_events.jsonl
├── docs/
│   ├── architecture.gif
│   ├── architecture.png
│   └── architecture.svg
├── notebooks/
│   ├── 00_databricks_validation_run.py
│   ├── 01_bronze_autoloader.py
│   ├── 02_silver_cdc_merge.py
│   ├── 03_gold_customer_orders.py
│   └── 04_liquid_clustering_maintenance.py
├── validation/
│   ├── executed-databricks-notebook.html
│   ├── results.gif
│   └── validation-results.md
├── resources/
│   └── lakehouse_job.yml
├── sql/
│   ├── 01_unity_catalog_setup.sql
│   └── 02_data_quality_checks.sql
├── src/lakehouse/
│   ├── rules.py
│   └── transformations.py
├── tests/
│   └── test_rules.py
└── databricks.yml
```

## Data model

### Bronze: `bronze.order_events`

Append-only raw order events landed by Auto Loader. Bronze keeps the source payload plus ingestion metadata so the pipeline can be replayed and audited.

### Silver: `silver.orders`

Clean, current-state orders after CDC processing. Each `order_id` appears once. Updates replace the previous version, and delete events remove the order from the current-state table.

### Quarantine: `silver.order_events_quarantine`

Events that fail validation, with the reason captured for review instead of silently dropping bad data.

### Gold: `gold.customer_daily_orders`

Business-ready daily customer aggregates: order count, gross revenue, average order value, and last order timestamp.

## Liquid Clustering design

Silver and Gold use Liquid Clustering on the columns most likely to be used in filters and joins:

```sql
CLUSTER BY (order_date, customer_id)
```

This avoids committing the table to a fixed partition layout on day one. As query patterns change, the clustering columns can evolve and `OPTIMIZE` can reorganize the data layout.

## Run in Databricks

1. Create the catalog, schemas, volume, and curated tables with `sql/01_unity_catalog_setup.sql`.
2. Upload `data/sample_order_events.jsonl` to the landing volume path used by the Bronze notebook.
3. Run the notebooks in order:
   - `01_bronze_autoloader.py`
   - `02_silver_cdc_merge.py`
   - `03_gold_customer_orders.py`
   - `04_liquid_clustering_maintenance.py`
4. Run `sql/02_data_quality_checks.sql` to verify duplicates, invalid values, and freshness.

The notebooks accept widgets for the catalog name, landing path, and checkpoint path so the same code can move across development and production workspaces.

## Deploy with Databricks Asset Bundles

Update the workspace host in `databricks.yml`, then validate and deploy:

```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run lakehouse_job
```

## Run local tests

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

The local tests cover the pure Python CDC and validation rules. The PySpark transformations are designed to run on Databricks or another Spark environment with Delta Lake available.

## Design decisions

- **Replayable Bronze:** raw events are retained before validation so bad logic can be fixed and reprocessed.
- **Quarantine instead of silent drops:** invalid records remain visible with a reason.
- **Current-state Silver:** CDC merges keep one trusted row per order for downstream consumers.
- **Query-driven layout:** Liquid Clustering aligns physical layout with actual filter patterns.
- **Governance first:** Unity Catalog three-level names keep data discoverable and access-controlled.
