# Insurance Claims & Quoting Lakehouse — Build Plan (phased)

> See the [project README](../README.md) for current status and the real
> incident log. Phases 1-5 and 8 are built and live-tested (Track A,
> Databricks Free Edition) — their phase docs below note exactly what was
> confirmed live, with links to `docs/runbook.md`. Phases 6-7 (Azure Data
> Factory orchestration, Azure-native monitoring) are Track B: documented
> below, not yet executed against real Azure, same status as project 1's own
> AWS Track B.

## Purpose
Build the Azure counterpart to `ecommerce-lakehouse-databricks`: an Azure
Databricks lakehouse with **two pipelines** — a streaming quote/application
ingest (Auto Loader + rescued data column) and a batch claims ingest with
**CDC (MERGE)** — governed by Unity Catalog, served as gold Delta tables,
and orchestrated by **Azure Data Factory** on **ADLS Gen2** storage.

## How this build is structured
Same discipline as project 1: each phase is broken into sub-phases, smallest
working increment first, system runnable at every step. Phases 1-5 and 8
mirror project 1's content almost exactly (the lakehouse mechanics don't
change); phase 6 is where this project actually diverges, since ADF
orchestration is a different paradigm from Airflow, not a relabeling of it.

## Phases and sub-phases

**Phase 1 — Streaming ingestion** ([01-phase1-streaming-ingestion.md](phases/01-phase1-streaming-ingestion.md))
1.1 land sample quote-event JSON in the ADLS Gen2 raw zone → 1.2 Auto Loader
read that only counts → 1.3 write bronze Delta with inferred schema →
1.4 add `rescuedDataColumn` + schema evolution (new product/rider fields
never silently dropped) → 1.5 add checkpointing + `availableNow` trigger.

**Phase 2 — Batch ingest + CDC** ([02-phase2-batch-cdc.md](phases/02-phase2-batch-cdc.md))
2.1 batch-read one claims change file into bronze (append-only) →
2.2 create empty `silver.claims` (current state) → 2.3 dedup changes to
latest-per-`claim_id` → 2.4 `MERGE` insert/update → 2.5 handle deletes
(withdrawn claims) → 2.6 make it incremental + idempotent — same COPY INTO
type-casting lesson from project 1's INC-6 applies here from day one:
explicit CASTs in the COPY INTO SELECT, not implicit STRING coercion.

**Phase 3 — Silver transforms & dims** ([03-phase3-silver-transform.md](phases/03-phase3-silver-transform.md))
3.1 quote-funnel event cleanup → 3.2 clean/typed claims →
3.3 `dim_products` → 3.4 `dim_agents` → 3.5 `dim_policyholders` with **PII
tagging** (email/DOB) — same pattern as `dim_users.email` in project 1.

**Phase 4 — Gold serving** ([04-phase4-gold-serving.md](phases/04-phase4-gold-serving.md))
4.1 `gold.daily_bind_summary` → 4.2 `gold.claims_summary` →
4.3 `gold.quote_to_bind_funnel` → 4.4 `OPTIMIZE`/`ZORDER` for query patterns
(claims filtered by `status`+`claim_type`, bind summary by date+product).

**Phase 5 — Data quality** ([05-phase5-data-quality.md](phases/05-phase5-data-quality.md))
5.1 row-count check (log only) → 5.2 null/key checks → 5.3 referential
integrity (claims → policies, claims → products) → 5.4 rescued-data-rate
check (quote events), **scoped to the latest ingest batch from day one** —
project 1 (INC-7) discovered the all-time-history version blocks the gate
forever after a resolved incident, so this project starts with the fix
already applied instead of rediscovering it → 5.5 wire `enforce()`.

**Phase 6 — Orchestration (Azure Data Factory)** ([06-phase6-orchestration-adf.md](phases/06-phase6-orchestration-adf.md))
**The real divergence from project 1.** 6.1 one ADF pipeline with a single
Databricks activity runs the batch ingest → 6.2 chain ingest → silver via
activity dependencies (ADF's `dependsOn`, not Airflow's `>>`) → 6.3 add gold
+ DQ activities → 6.4 ADF trigger schedule (tumbling window trigger) +
timeouts/retries at the activity level → 6.5 a separate ADF pipeline for
maintenance (`OPTIMIZE`/`VACUUM`), on its own trigger. Document the
Linked Service auth model (Databricks access connector / service principal,
not a PAT hardcoded into ADF) as its own subsection — this is the part
worth being precise about in an interview.

**Phase 7 — Monitoring & alerting** ([07-phase7-monitoring.md](phases/07-phase7-monitoring.md))
7.1 stream progress metrics (`StreamingQueryListener`) → 7.2 ADF pipeline-run
failure alerts (Azure Monitor / Log Analytics, the Azure-native equivalent
of Airflow's on-failure callbacks) → 7.3 DQ metrics as a trend → 7.4 a
simple health dashboard query.

**Phase 8 — Incident, RCA & wrap-up** ([08-phase8-incident-and-wrapup.md](phases/08-phase8-incident-and-wrapup.md))
8.1 seed a schema-drift incident (new product/rider field + a bad value) →
8.2 detect via rescued-data-rate → 8.3 root-cause from bronze → 8.4 fix +
backfill → 8.5 postmortem, **written from what actually happens on the live
Azure run** — project 1's runbook makes the mistake of clear this project
should avoid repeating: don't let illustrative and real incidents blur
together (see `ecommerce-lakehouse-databricks/docs/runbook.md`'s header note
for why that distinction matters) → 8.6 interview narrative, leading with
the AWS/Azure contrast this time, not just the two-pipeline contrast.

## The rule that ties it together
Same as project 1: every sub-phase is runnable and demonstrable, and nothing
gets written up as validated until it has actually been run on a live Azure
Databricks workspace — not reasoned about locally. Phase 8's postmortem in
particular should only ever describe things that were genuinely hit, the
same standard project 1's runbook was held to after the fact.
