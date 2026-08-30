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

## Scoping decision: latest batch only, not all-time history (INC-7)
The rescued-rate check filters `bronze.clickstream_events` to rows matching
`MAX(_ingest_ts)` before computing the rate, instead of scanning the table's
entire history. Scoped to all-time, one resolved drift incident would keep
the DQ gate permanently red even after the source system is fixed — the
check would answer "did this ever happen" instead of "is this happening
now." This required `stream_clickstream_autoloader.py` to stamp one
deterministic, Python-captured `_ingest_ts` per run (`F.lit(run_ts)`)
instead of `F.current_timestamp()`, which assigns a distinct value per row
and makes "the latest batch" impossible to select. See
`docs/runbook.md` INC-7 for the full incident writeup.

## Validated live (Databricks Free Edition, Track A)
- **Forcing a genuine cast failure:** `inferColumnTypes=false` alone made
  Auto Loader treat every column as a string, so a bad `cart_value` never
  actually failed to cast — the rescued rate stayed at 0.0 even with seeded
  drift. Fixed with `cloudFiles.schemaHints = "cart_value DOUBLE"`, which
  forces a real type-cast attempt and lets `"not_a_number"` genuinely land in
  `_rescued_data`.
- **Gate correctly failed on real drift:** with the seeded schema-drift file
  present, `clickstream_rescued_rate` measured `0.071` (1 of 14 rows,
  all-time-scoped at that point) — above the `0.05` threshold — and
  `enforce()` raised, failing the Airflow/job task as designed.
- **Gate correctly recovered:** after adding a clean day-3 file and applying
  the latest-batch scoping fix, the same check measured `0.000 (n=6)` —
  scoped to just the new batch — and passed, while the original drifted rows
  stayed on record in bronze for audit.

**Done when:** `python src/dq/validation_rules.py` prints PASS/FAIL per check
and raises when the rescued rate exceeds its threshold. (Confirmed against a
real Databricks job run, not just local reasoning — see `docs/runbook.md`
INC-7.)
