-- Housekeeping run by the Cloud Composer maintenance DAG (weekly). Keeps
-- small files compacted and reclaims tombstoned data. ZORDER matches query
-- patterns: orders filtered by warehouse+status; delivery summary by
-- date+carrier.

OPTIMIZE logistics.silver.orders ZORDER BY (order_id);
OPTIMIZE logistics.silver.dim_customers ZORDER BY (customer_id);
OPTIMIZE logistics.gold.daily_delivery_summary ZORDER BY (delivery_date, name);
OPTIMIZE logistics.gold.order_fulfillment_summary ZORDER BY (region, status);

-- Recompute stats for the optimizer.
ANALYZE TABLE logistics.silver.orders COMPUTE STATISTICS;

-- Reclaim files older than the default 7-day retention (safe for time travel).
VACUUM logistics.silver.orders;
VACUUM logistics.bronze.order_changes;
VACUUM logistics.gold.daily_delivery_summary;
