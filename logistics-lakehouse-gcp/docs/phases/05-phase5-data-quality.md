# Phase 5 — Data Quality (observe, then enforce)

**Goal:** catch bad data before it reaches gold, with thresholds calibrated
on real runs instead of guessed. Code: `src/dq/validation_rules.py`

## Checks (each log-only first, then enforced)
- **`orders_row_count`** — `silver.orders` must be non-empty.
- **`orders_null_keys`** — `order_id`/`customer_id` never null.
- **`orders_customer_fk` / `orders_warehouse_fk`** — referential integrity:
  every order's `customer_id`/`warehouse_id` exists in the corresponding
  dim table (left-anti join count = 0).
- **`shipment_rescued_rate`** (the signature check) — fraction of
  `bronze.shipment_events` rows with non-null `_rescued_data`, **scoped to
  the latest ingest batch only** (`_ingest_ts = MAX(_ingest_ts)`), not the
  table's entire history — the same lesson `ecommerce-lakehouse-databricks`
  learned the hard way as its INC-7, applied here from day one so one
  resolved incident doesn't permanently block the gate. Depends on
  `stream_shipments_autoloader.py` stamping one deterministic,
  Python-captured `_ingest_ts` per run rather than `F.current_timestamp()`.
- **`enforce()`** — raises on any failure so the Cloud Composer
  `data_quality_gate` task fails loudly, with `retries=0` (a data failure
  won't fix itself on retry, unlike an infra blip).

## Validated live against real seeded bad data (INC-2)
Day 2's sample data seeded one malformed event (`evt_3009`,
`"temperature_c":"ERR"`) alongside a harmless new field (`customs_status`).
Live run result: `shipment_rescued_rate = 1/5 = 20%` against the 5%
threshold — `enforce()` correctly raised
`ValueError: Data quality failed: shipment_rescued_rate`, and the batch was
blocked from silently propagating. Day 3's clean data then passed cleanly
(`rate = 0.0`), confirming the latest-batch-only scoping self-heals the
moment bad data stops arriving, rather than staying red forever. Full
evidence (the exact query, the exact rescued row) in `docs/runbook.md`
INC-2.

**Done when:** `python src/dq/validation_rules.py` prints PASS/FAIL per
check and raises when the rescued rate exceeds threshold — confirmed
against a real seeded failure on real GCP infrastructure, not just local
reasoning.
