# Phase 3 — Silver Transforms & Dimensions

**Goal:** clean/conform both streams into query-ready silver, and isolate
PII.

Code: `src/silver/silver_shipment_funnel.py`, `dim_warehouses.py`,
`dim_carriers.py`, `dim_customers.py`

## 3.1 Shipment funnel aggregation
`silver_shipment_funnel.py` reads `bronze.shipment_events` as a stream,
filters null `shipment_id`s, and aggregates into **one row per
shipment per 30-minute window** — pickup/transit/delivery flags,
`peak_temperature_c` (deliberately `F.max`, not "latest known" — the number
that matters for cold-chain compliance is the *highest* temperature reached
anywhere in the journey), and a `rescued_event_count` derived from
`_rescued_data`. A `withWatermark("event_ts", "2 hours")` bounds streaming
state.

## 3.2 Orders
Already current-state from Phase 2; silver keeps typed columns +
`_updated_ts`.

## 3.3 dim_warehouses / 3.4 dim_carriers
Overwrite snapshots from `bronze.warehouses` / `bronze.carriers`
(dedup on the natural key). No PII in either — carriers and warehouses are
business entities, not customers.

## 3.5 dim_customers + PII isolation
`email` and `shipping_address` are PII. Both are tagged in Unity Catalog
(`ALTER TABLE ... ALTER COLUMN ... COMMENT 'PII: ...'` + a `classification`
table tag), and **neither is propagated to gold** — gold joins on
`customer_id`/`region` only. Same governance-by-construction boundary as
project 1's `dim_users.py` and project 2's `dim_policyholders.py`.

**Done when:** `silver.shipment_funnel_events`, `silver.dim_warehouses`,
`silver.dim_carriers`, and `silver.dim_customers` all exist, PII columns are
tagged, and the funnel table shows correct flags — confirmed live with real
row counts (`silver.dim_warehouses=3`, `silver.dim_carriers=3`,
`silver.dim_customers=4`) after a real Composer run.
