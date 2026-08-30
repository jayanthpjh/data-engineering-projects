# Phase 6 — Orchestration with Azure Data Factory

> **Status: documented, not yet executed.** Everything on this page is the
> Track B design — the real divergence from project 1. Track A (this
> project's live-tested path) deploys and runs via the Databricks Asset
> Bundle CLI directly (`databricks bundle run`), with no ADF involved; see
> `PLAYBOOK.md` §A5. This phase doc describes what Track B's ADF layer would
> do once actually built against real Azure — matching project 1's own
> Track B (Airflow-on-AWS), which was also written up but never run.

**Goal:** drive the batch + CDC pipeline and maintenance from Azure Data
Factory, modeling dependencies as pipeline activities instead of a DAG.
Planned artifacts: `adf/linked_services/`, `adf/pipelines/`, `adf/triggers/`.

## Why ADF drives batch but not the stream
The quote stream runs continuously as a supervised Databricks job, same as
project 1's clickstream stream under Airflow. ADF would schedule the
**batch** side (claims CDC → dims → gold → DQ) and the maintenance work.
Wrapping a long-running stream inside a scheduled pipeline is the same
anti-pattern in ADF as it is in Airflow — the activity would never
"finish."

## 6.1 One pipeline, one Databricks activity
`insurance_claims_pipeline.json` (planned) would use a **Databricks Notebook
or Python activity**, one per stage, calling the same `src/` scripts this
project's Asset Bundle already runs on Track A — no code fork between
tracks, only the trigger mechanism changes.

## 6.2 Chain stages via `dependsOn`
ADF's activity dependency model (`dependsOn: [{activity, dependencyConditions:
["Succeeded"]}]`) is declarative like Airflow's `>>`, but expressed per-
activity inside one pipeline JSON rather than as DAG edges in Python:
```
bronze_claims_ingest -> silver_claims_cdc -> [dim_products, dim_agents, dim_policyholders]
   -> gold_claims_summary, gold_daily_bind_summary, gold_quote_to_bind_funnel -> data_quality_gate
```
This is the same dependency shape already proven correct in `databricks.yml`
(Track A) — see `docs/runbook.md`.

## 6.3 Gold + DQ activities
Appended the same way, using each activity's `dependsOn` to mirror
`databricks.yml`'s task graph exactly.

## 6.4 Trigger + retries/timeouts
A **tumbling window trigger** (ADF's closest analog to a cron-scheduled DAG)
would drive daily runs. Retries/timeouts are set at the **activity** level
(`policy: {retry, retryIntervalInSeconds, timeout}`) rather than a DAG-level
default — same "retries for infra, not for data" posture as project 1: the
`data_quality_gate` activity would set `retry: 0` for the same reason its
Airflow counterpart does.

## 6.5 Separate maintenance pipeline
A second ADF pipeline, on its own (weekly) trigger, would run
`sql/maintenance/optimize_vacuum.sql` through a Databricks SQL activity —
kept separate so a VACUUM failure never looks like a pipeline failure, same
reasoning as project 1's separate `ecommerce_maintenance` DAG.

## Linked Service auth (the part worth being precise about)
ADF authenticates to Databricks via a **Linked Service** — planned as a
Databricks access connector / Azure AD service principal, not a static PAT
hardcoded into the Linked Service JSON. This is the Azure-native equivalent
of project 1's "don't put secrets in the DAG" posture, adapted to how ADF
actually authenticates: the Linked Service references a Key Vault-backed
secret or a managed identity, never a plaintext token in source control.

**Done when** (Track B, not yet executed): an ADF pipeline manually
triggered against a real Azure Databricks workspace runs all activities in
order with the DQ gate last, and a tumbling window trigger fires it on
schedule without manual intervention.
