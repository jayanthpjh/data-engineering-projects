# Phase 6 — Orchestration with Cloud Composer

**Goal:** drive the batch + CDC pipeline and maintenance from a real Cloud
Composer environment — **the phase this project is actually built to
execute, not just design.** Code: `airflow/dags/`

## Why Composer drives batch but not the stream
The shipment-tracking stream runs as its own supervised Databricks job, not
inside a scheduled DAG — wrapping a long-running stream inside a daily DAG
is the same anti-pattern it would be in projects 1-2. Composer schedules the
**batch** side (orders ingest → CDC → dims → gold → DQ) and weekly
maintenance.

## 6.1 The `notebook_task` pattern (lasting side effect of INC-1)
Every task — batch or streaming, manual CLI or Composer-triggered — submits
as a `notebook_task` pointing at one generic parameterized notebook
(`notebooks/run_task.py`, widgets: `module`/`func`/`load_date`), never
`spark_python_task` pointing directly at `src/**/*.py`. This wasn't the
actual root fix for INC-1's checkpoint failure (that was the UC Volume
move), but it was already built, validated, and kept as an extra layer of
insulation — see `docs/runbook.md` INC-1's closing note.

## 6.2 Real incident: the DAG's payload shape was rejected outright (INC-3)
The first real Composer-triggered run failed on every task with:
```
INVALID_PARAMETER_VALUE: One of job_cluster_key, new_cluster, or
existing_cluster_id must be specified. For serverless compute, please use
multi-task with tasks array instead.
```
`DatabricksSubmitRunOperator`'s default payload (`{"notebook_task": {...}}`
at the top level) is the Jobs API's **single-task** shape, which requires a
cluster spec — none of which exist for serverless. Every manual CLI
validation run all session had accidentally used the **multi-task**
(`{"tasks": [...]}`) shape from the start and never hit this. Fixed by
wrapping every task in `_notebook_task()`'s output as a one-element `tasks`
array with a `task_key`. Full diagnosis and fix in `docs/runbook.md` INC-3.

## 6.3 Build the DAG
`logistics_batch_pipeline` — one task per stage:
```
[bronze_orders_ingest, bronze_reference_ingest]
  -> silver_orders_cdc, [dim_warehouses, dim_carriers, dim_customers]
  -> gold_order_fulfillment_summary, gold_daily_delivery_summary, gold_shipment_funnel
  -> data_quality_gate
```
`bronze_reference_ingest` is wired as a **real** dependency for the three
dim tasks from day one (see Phase 2's INC-8 note) — this project's Airflow
path is the one actually meant to run, unlike a documented-but-unexecuted
Track B.

## 6.4 Environment + connection setup (real gotchas)
- Composer environment creation requires an **explicit
  `--service-account`** — omitting it fails with
  `INVALID_ARGUMENT: Composer environment service account is required to
  be explicitly specified.`
- The Airflow `databricks_default` connection is set via
  `gcloud composer environments run ... connections -- add ...`; re-running
  `add` against an existing connection fails with "already exists" — needs
  a `connections -- delete` first.
- `logistics_databricks_notebook_path` is set as an Airflow Variable rather
  than hardcoded, so the notebook location can move without a DAG edit.

## 6.5 Separate maintenance DAG
`logistics_maintenance` runs weekly via `DatabricksSqlOperator` against a
SQL warehouse — a different execution path than the batch DAG's serverless
job submissions, and one that was never affected by INC-1/INC-3 since SQL
warehouse access routes through Unity Catalog credentials directly.

**Done when, confirmed live on real Cloud Composer:** `logistics_batch_pipeline`
triggered via `dags trigger`, ran end to end
(`manual__2026-08-31T07:30:13+00:00`, `state: success`, 07:30:13 → 07:35:08),
and was verified with real row counts across every table in its path — not
just a green DAG state. Composer was torn down immediately afterward
(§B10, continuous billing) once that was confirmed.
