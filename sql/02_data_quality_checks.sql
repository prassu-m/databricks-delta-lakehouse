-- Data quality checks for the Silver and Gold layers.

-- 1. Silver should contain one current row per order.
SELECT
    order_id,
    COUNT(*) AS row_count
FROM lakehouse_demo.silver.orders
GROUP BY order_id
HAVING COUNT(*) > 1;

-- 2. Required Silver fields should not be null and amounts should not be negative.
SELECT
    COUNT(*) AS invalid_silver_rows
FROM lakehouse_demo.silver.orders
WHERE order_id IS NULL
   OR customer_id IS NULL
   OR order_date IS NULL
   OR event_timestamp IS NULL
   OR amount IS NULL
   OR amount < 0;

-- 3. Quarantine volume by reason.
SELECT
    invalid_reason,
    COUNT(*) AS quarantined_events
FROM lakehouse_demo.silver.order_events_quarantine
GROUP BY invalid_reason
ORDER BY quarantined_events DESC;

-- 4. Gold freshness and revenue sanity check.
SELECT
    MAX(order_date) AS latest_order_date,
    SUM(order_count) AS completed_orders,
    SUM(gross_revenue) AS gross_revenue
FROM lakehouse_demo.gold.customer_daily_orders;
