# Phase 3 — Silver Transforms & Dimensions

**Goal:** clean/conform both streams into query-ready silver, and isolate PII.

Code: `src/silver/silver_quote_funnel.py`, `silver_claims_cdc.py` (Phase 2),
`dim_products.py`, `dim_agents.py`, `dim_policyholders.py`

## 3.1 Quote funnel aggregation
`silver_quote_funnel.py` reads bronze as a stream, casts `event_ts`, and
aggregates events into **one row per quote** (funnel flags
`did_select_coverage` / `did_submit_application` / `did_bind`, plus the
latest `premium_estimate`). A **watermark**
(`withWatermark("event_ts", "2 hours")`) over 30-minute windows bounds
streaming state — see `docs/runbook.md` Design Notes for exactly how that
delays the newest quote's row. It also carries `rescued_event_count` so drift
stays visible downstream.

## 3.2 Clean claims
Already current-state from Phase 2; silver keeps typed columns + `_updated_ts`.

## 3.3 dim_products, 3.4 dim_agents
Overwrite snapshots from `bronze.products` / `bronze.agents` (dedup on
`product_code` / `agent_id`). Structured so SCD-2 history could be added
later without touching gold. `dim_agents` carries no PII — agents are
business contacts, not policyholders.

## 3.5 dim_policyholders + PII isolation
`email` **and** `date_of_birth` are PII here (a stricter bar than project
1's single PII field, since DOB plus state is close to individually
identifying for an insurer). Both are:
- tagged in Unity Catalog: `ALTER TABLE ... ALTER COLUMN ... COMMENT
  'PII: ...'` and `SET TAGS ('classification'='pii')`,
- and **never propagated to gold** — gold and downstream analysts join on
  `policy_id` + `state` only.

So PII cannot physically leak into serving tables — governance by
construction, not by policy doc, same posture as project 1's `dim_users`.

## Validated live (Databricks Free Edition, Track A)
`DESCRIBE TABLE EXTENDED insurance.silver.dim_policyholders` confirmed both
column comments landed exactly as coded: `email` → `PII: policyholder
email`, `date_of_birth` → `PII: policyholder date of birth`. The `SET TAGS`
call is wrapped in a try/except (governance tags can be skipped without
failing the job on a metastore that doesn't support them) — worth
re-verifying via `SHOW TBLPROPERTIES` or the Catalog Explorer UI in your own
workspace, since it wasn't independently confirmed beyond the comments.

**Done when:** `silver.quote_funnel_events`, `silver.claims`,
`silver.dim_products`, `silver.dim_agents`, and `silver.dim_policyholders`
all exist, `email`/`date_of_birth` are tagged PII, and the funnel table
shows correct flags per quote (confirmed live against the sample data — see
`docs/runbook.md`).
