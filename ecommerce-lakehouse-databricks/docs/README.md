# E-Commerce Lakehouse — Tutorial / Build Plan (phased)

> This is the **learner's path** through the project: eight phases, each a
> runnable increment. Coming from the [project README](../README.md)? Start
> here. Something broke while following along? Check
> [`docs/runbook.md`](runbook.md) — INC-5 onward are real bugs hit and
> fixed while live-testing this project on Databricks; INC-1–4 are
> illustrative examples of the same format.

## Purpose
Build a Databricks lakehouse for e-commerce data with **two pipelines** — a
streaming clickstream ingest (Auto Loader + rescued data column) and a batch
orders ingest with **CDC (MERGE)** — governed by Unity Catalog, served as
gold Delta tables, and orchestrated by Airflow on AWS S3 storage.

## How this build is structured
Each phase is broken into **sub-phases**: the smallest working increment
first, then one capability at a time, in the order you'd actually build and
demo it. At every sub-phase the system is **runnable** — never a half-written
fragment. That is what turns the project into a *story* ("first I proved X,
then added Y because Z") instead of a static artifact.

## Phases and sub-phases

**Phase 1 — Streaming ingestion** ([01-phase1-streaming-ingestion.md](phases/01-phase1-streaming-ingestion.md))
1.1 land sample clickstream JSON in the raw zone → 1.2 Auto Loader read that
only counts → 1.3 write bronze Delta with inferred schema →
1.4 add **`rescuedDataColumn`** + schema evolution (the "never drop a field"
increment) → 1.5 add checkpointing + `availableNow` trigger for safe reruns.

**Phase 2 — Batch ingest + CDC** ([02-phase2-batch-cdc.md](phases/02-phase2-batch-cdc.md))
2.1 batch-read one orders file into bronze (append-only raw changes) →
2.2 create empty `silver.orders` (current state) →
2.3 dedup changes to latest-per-`order_id` → 2.4 **`MERGE` insert/update** →
2.5 handle **deletes** (`WHEN MATCHED AND op='D' THEN DELETE`) →
2.6 make it incremental (only new changes) + idempotent.

**Phase 3 — Silver transforms & dims** ([03-phase3-silver-transform.md](phases/03-phase3-silver-transform.md))
3.1 sessionize clickstream → 3.2 clean/typed orders →
3.3 `dim_products` → 3.4 `dim_users` with **PII tagging** + SCD-ish handling.

**Phase 4 — Gold serving** ([04-phase4-gold-serving.md](phases/04-phase4-gold-serving.md))
4.1 `gold.daily_sales` → 4.2 `gold.product_performance` funnel →
4.3 `gold.session_funnel` → 4.4 `OPTIMIZE`/`ZORDER` for query patterns.

**Phase 5 — Data quality** ([05-phase5-data-quality.md](phases/05-phase5-data-quality.md))
5.1 row-count check (log only) → 5.2 null/key checks →
5.3 referential integrity (orders → products) →
5.4 rescued-data-rate check (clickstream) → 5.5 wire `enforce()` to fail the job.

**Phase 6 — Orchestration** ([06-phase6-orchestration-airflow.md](phases/06-phase6-orchestration-airflow.md))
6.1 one Airflow task runs the batch ingest → 6.2 chain ingest → silver →
6.3 add gold + DQ dependencies → 6.4 retries/timeouts/SLAs →
6.5 separate maintenance DAG (`OPTIMIZE`/`VACUUM`).

**Phase 7 — Monitoring & alerting** ([07-phase7-monitoring.md](phases/07-phase7-monitoring.md))
7.1 stream progress metrics (`StreamingQueryListener`) → 7.2 job-failure
alerting → 7.3 DQ metrics as a trend → 7.4 a simple health dashboard query.

**Phase 8 — Incident, RCA & wrap-up** ([08-phase8-incident-and-wrapup.md](phases/08-phase8-incident-and-wrapup.md))
8.1 seed a real incident (schema drift blows up a downstream cast) →
8.2 detect via rescued-data-rate alarm → 8.3 root-cause from bronze →
8.4 fix + backfill → 8.5 postmortem → 8.6 interview narrative.

## The rule that ties it together
Every sub-phase is runnable and demonstrable. That's the difference between
incremental development and showing code snippets out of order.
