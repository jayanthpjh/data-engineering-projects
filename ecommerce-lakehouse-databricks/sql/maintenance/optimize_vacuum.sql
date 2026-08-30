-- Housekeeping run by the Airflow maintenance DAG (weekly). Keeps small files
-- compacted and reclaims tombstoned data. ZORDER matches query patterns:
-- daily_sales is filtered by date+category; product_performance by product_id.

OPTIMIZE ecommerce.silver.orders ZORDER BY (order_id);
OPTIMIZE ecommerce.gold.daily_sales ZORDER BY (order_date, category);
OPTIMIZE ecommerce.gold.product_performance ZORDER BY (product_id);

-- Recompute stats for the optimizer.
ANALYZE TABLE ecommerce.silver.orders COMPUTE STATISTICS;

-- Reclaim files older than the default 7-day retention (safe for time travel).
VACUUM ecommerce.silver.orders;
VACUUM ecommerce.bronze.orders_changes;
VACUUM ecommerce.gold.daily_sales;
