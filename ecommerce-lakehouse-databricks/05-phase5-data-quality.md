# Phase 5 — Data Quality (observe, then enforce)

**Goal:** catch bad data before it reaches gold, with thresholds calibrated on
real runs instead of guessed. Code: `src/dq/validation_rules.py`

## Build order (each check log-only first)
- **5.1 row count** — `silver.orders` must be non-empty.
- **5.2 null keys** — `order_id` / `product_id` never null.
- **5.3 referential integrity** — every ordered `product_id` exists in
  `dim_products` (left-anti join count = 0).
- **5.4 rescued-data rate (the signature check)** — fraction of
  `bronze.clickstream_events` rows with non-null `_rescued_data`. A spike means
  the upstream schema drifted. This check only exists because Phase 1 kept a
  rescued column.
- **5.5 enforce** — after watching the metrics log-only for a while, wire
  `enforce()` to raise on any failure so the Airflow `data_quality_gate` task
  fails loudly.

## Retry philosophy
The DQ gate runs with `retries=0`. Infra failures are retried (Airflow default
on other tasks); **data** failures are not — a rerun won't fix a bad upstream
file, it just burns compute and delays the alert.

**Done when:** `python src/dq/validation_rules.py` prints PASS/FAIL per check
and raises when the rescued rate exceeds its threshold.
