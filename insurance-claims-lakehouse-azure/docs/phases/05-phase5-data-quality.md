# Phase 5 — Data Quality (observe, then enforce)

**Goal:** catch bad data before it reaches gold, with thresholds calibrated
on real runs instead of guessed. Code: `src/dq/validation_rules.py`

## Build order (each check log-only first)
- **5.1 row count** — `silver.claims` must be non-empty.
- **5.2 null keys** — `claim_id` / `policy_id` never null.
- **5.3 referential integrity** — every claim's `policy_id` exists in
  `dim_policyholders` (left-anti join count = 0).
- **5.4 rescued-data rate (the signature check)** — fraction of
  `bronze.quote_events` rows with non-null `_rescued_data`. A spike means
  underwriting shipped a new product/rider field, or a bad value, upstream.
  This check only exists because Phase 1 kept a rescued column.
- **5.5 enforce** — after watching the metrics log-only for a while, wire
  `enforce()` to raise on any failure so the ADF pipeline activity fails
  loudly.

## Retry philosophy
The DQ gate is not retried. Infra failures are retried at the ADF activity
level; **data** failures are not — a rerun won't fix a bad upstream file, it
just burns compute and delays the alert.

## Scoping decision: latest batch only, not all-time history — applied from day one
Unlike project 1 (which discovered this the hard way as INC-7, after
shipping an all-time-scoped check), the rescued-rate check here was **built
scoped to `MAX(_ingest_ts)` from the start**. Scoped to all-time, one
resolved drift incident would keep the DQ gate permanently red even after
the source system is fixed — the check would answer "did this ever happen"
instead of "is this happening now." This required
`stream_quotes_autoloader.py` to stamp one deterministic, Python-captured
`_ingest_ts` per run (`F.lit(run_ts)`) instead of `F.current_timestamp()`,
which assigns a distinct value per row and makes "the latest batch"
impossible to select.

## Validated live (Databricks Free Edition, Track A) — and this time the design decision was tested for real, not just applied preemptively
1. **Gate correctly failed on real drift, on the very first run:**
   `quote_rescued_rate` measured `0.0909` (1 of 11 rows, the first-ever
   ingest batch) — above the `0.05` threshold — and `enforce()` raised,
   failing the job task as designed.
2. **Root-caused from bronze:** `SELECT ... WHERE _rescued_data IS NOT NULL`
   showed exactly one row — `q_5003`, from `events_2026_08_02.json`, with
   the raw `"premium_estimate":"TBD"` value preserved in `_rescued_data`.
3. **Gate correctly recovered** after adding a clean day-3 file: the same
   check measured `0.0 (n=8)` — scoped to just that new batch — and passed,
   while the original bad row stayed queryable in bronze for audit. This
   confirms the day-one scoping decision actually works under a real
   fail → root-cause → recover sequence, not just in design.

**Done when:** `python src/dq/validation_rules.py` prints PASS/FAIL per check
and raises when the rescued rate exceeds its threshold. (Confirmed against a
real Databricks job run — see `docs/runbook.md` INC-1.)
