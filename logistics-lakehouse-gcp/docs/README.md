# Logistics & Supply Chain Lakehouse — Build Plan (phased)

> **Status: all phases below have been built and live-tested against real
> GCP + Databricks-on-Google-Cloud infrastructure** — see the
> [project README §10](../README.md#10-what-was-actually-run-real-gcp--databricks-on-gcp)
> for what was actually run, and [`runbook.md`](./runbook.md) for the real
> incidents hit and fixed. This document is kept as-is below as the
> original phase-by-phase plan, for reference.

## Purpose
Build the third cloud counterpart to `ecommerce-lakehouse-databricks` (AWS/
Airflow) and `insurance-claims-lakehouse-azure` (Azure/ADF): a Databricks
lakehouse on **Google Cloud** with **two pipelines** — a streaming shipment-
tracking ingest (Auto Loader + rescued data column) and a batch order-
fulfillment ingest with **CDC (MERGE)** — governed by Unity Catalog, served
as gold Delta tables, and orchestrated by **Cloud Composer** (managed
Airflow).

## How this build is structured
Same discipline as projects 1-2: each phase is broken into sub-phases,
smallest working increment first, system runnable at every step. Phases 1-5
and 8 mirror projects 1-2's content almost exactly (the lakehouse mechanics
don't change across clouds). Phase 6 (Cloud Composer) is a partial return to
project 1's Airflow paradigm rather than a new one — the real difference
this time is that **Phase 6 is meant to actually run**, against a real
Composer environment, rather than stay a documented design like project 2's
ADF phase did.

## Phases and sub-phases

**Phase 1 — Streaming ingestion** ([01-phase1-streaming-ingestion.md](phases/01-phase1-streaming-ingestion.md))
1.1 land sample shipment-scan JSON in the GCS raw zone → 1.2 Auto Loader read
that only counts → 1.3 write bronze Delta with inferred schema → 1.4 add
`rescuedDataColumn` + schema evolution (new carrier/sensor fields never
silently dropped) + a `schemaHints` pin on `temperature_c` so a malformed
cold-chain reading genuinely rescues, not just infers as a harmless string →
1.5 add checkpointing + `availableNow` trigger.

**Phase 2 — Batch ingest + CDC** ([02-phase2-batch-cdc.md](phases/02-phase2-batch-cdc.md))
2.1 batch-read one order change file into bronze (append-only) → 2.2 create
empty `silver.orders` (current state) → 2.3 dedup changes to latest-per-
`order_id` → 2.4 `MERGE` insert/update → 2.5 handle deletes (cancelled
orders) → 2.6 make it incremental + idempotent — the COPY INTO type-casting
lesson from project 1's INC-6 (explicit CASTs in the SELECT, not implicit
STRING coercion) applies here from day one, same as project 2.

**Phase 3 — Silver transforms & dims** ([03-phase3-silver-transform.md](phases/03-phase3-silver-transform.md))
3.1 shipment-funnel event cleanup → 3.2 clean/typed orders → 3.3
`dim_warehouses` → 3.4 `dim_carriers` → 3.5 `dim_customers` with **PII
tagging** (email/shipping address) — same pattern as `dim_policyholders` in
project 2.

**Phase 4 — Gold serving** ([04-phase4-gold-serving.md](phases/04-phase4-gold-serving.md))
4.1 `gold.daily_delivery_summary` → 4.2 `gold.order_fulfillment_summary` →
4.3 `gold.shipment_funnel` → 4.4 `OPTIMIZE`/`ZORDER` for query patterns
(orders filtered by warehouse+status, delivery summary by date+carrier).

**Phase 5 — Data quality** ([05-phase5-data-quality.md](phases/05-phase5-data-quality.md))
5.1 row-count check (log only) → 5.2 null/key checks → 5.3 referential
integrity (orders → customers, orders → warehouses) → 5.4 rescued-data-rate
check (shipment events), **scoped to the latest ingest batch from day one**
— projects 1-2 already learned this lesson (project 1's INC-7); this project
starts with the fix already applied → 5.5 wire `enforce()`.

**Phase 6 — Orchestration (Cloud Composer)** ([06-phase6-orchestration-composer.md](phases/06-phase6-orchestration-composer.md))
**The phase this project is actually built to execute, not just design.**
6.1 stand up a Cloud Composer environment, install the Databricks provider →
6.2 one DAG using `DatabricksSubmitRunOperator`, order-fulfillment stages
chained ingest → CDC → dims → gold → DQ, same operator family as project
1's Airflow DAG → 6.3 a separate weekly maintenance DAG for
`OPTIMIZE`/`VACUUM` → 6.4 Airflow connection backed by Secret Manager, not a
plaintext token → 6.5 trigger it for real and confirm the run in the
Composer UI and the Databricks Jobs UI both.

**Phase 7 — Monitoring & alerting** ([07-phase7-monitoring.md](phases/07-phase7-monitoring.md))
7.1 stream progress metrics (`StreamingQueryListener`) → 7.2 Airflow
`on_failure_callback` (same mechanism as project 1, now running on Composer)
→ 7.3 DQ metrics as a trend → 7.4 a simple health dashboard query.

**Phase 8 — Incident, RCA & wrap-up** ([08-phase8-incident-and-wrapup.md](phases/08-phase8-incident-and-wrapup.md))
8.1 seed a schema-drift incident (new carrier field + a bad `temperature_c`
reading) → 8.2 detect via rescued-data-rate → 8.3 root-cause from bronze →
8.4 fix + backfill → 8.5 postmortem, written from what actually happens on
the live GCP run — only real entries, same discipline as projects 1-2 →
8.6 interview narrative, leading with "three clouds, one pattern, and the
one time I actually paid for and ran the real thing" this time.

## The rule that ties it together
Same as projects 1-2: every sub-phase is runnable and demonstrable, and
nothing gets written up as validated until it has actually been run — this
time against a real Databricks-on-GCP workspace and a real Cloud Composer
environment, not Free Edition and not just reasoned about locally. Phase 8's
postmortem in particular should only ever describe things that were
genuinely hit.
