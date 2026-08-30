-- Housekeeping run by the ADF maintenance pipeline (weekly). Keeps small files
-- compacted and reclaims tombstoned data. ZORDER matches query patterns:
-- claims_summary is grouped by claim_type/status; daily_bind_summary by date+category.

OPTIMIZE insurance.silver.claims ZORDER BY (claim_id);
OPTIMIZE insurance.silver.dim_policyholders ZORDER BY (policy_id);
OPTIMIZE insurance.gold.daily_bind_summary ZORDER BY (bind_date, category);
OPTIMIZE insurance.gold.claims_summary ZORDER BY (claim_type, status);

-- Recompute stats for the optimizer.
ANALYZE TABLE insurance.silver.claims COMPUTE STATISTICS;

-- Reclaim files older than the default 7-day retention (safe for time travel).
VACUUM insurance.silver.claims;
VACUUM insurance.bronze.claims_changes;
VACUUM insurance.gold.daily_bind_summary;
