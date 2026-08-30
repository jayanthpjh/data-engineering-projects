# Phase 3 — Silver Transforms & Dimensions

**Goal:** clean/conform both streams into query-ready silver, and isolate PII.

Code: `src/silver/silver_clickstream.py`, `dim_products.py`, `dim_users.py`

## 3.1 Sessionize clickstream
`silver_clickstream.py` reads bronze as a stream, casts `event_ts`, drops rows
with no `session_id`, and aggregates events into **one row per session**
(counts, `did_add_to_cart`, `did_checkout`, duration). A **watermark**
(`withWatermark("event_ts", "2 hours")`) bounds streaming state. It also carries
`rescued_event_count` so drift stays visible downstream.

## 3.2 Clean orders
Already current-state from Phase 2; silver keeps typed columns + `_updated_ts`.

## 3.3 dim_products
Overwrite snapshot from `bronze.products` (dedup on `product_id`). Structured so
an SCD-2 history could be added later without touching gold.

## 3.4 dim_users + PII isolation
`email` is PII. We:
- tag it in Unity Catalog: `ALTER TABLE ... ALTER COLUMN email COMMENT 'PII...'`
  and `SET TAGS ('classification'='pii')`,
- and **never propagate email to gold** (gold joins on `user_id`/`country`).

So PII cannot physically leak into serving tables — governance by construction,
not by policy doc.

**Done when:** `silver.clickstream_sessions`, `silver.dim_products`, and
`silver.dim_users` exist, email is tagged PII, and sessions show correct funnel
flags.
