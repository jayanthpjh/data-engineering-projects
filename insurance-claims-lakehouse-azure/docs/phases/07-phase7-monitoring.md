# Phase 7 — Monitoring & Alerting

> **Status: documented, not yet executed.** Same caveat as Phase 6 — this is
> the Azure-native monitoring design for Track B. Track A's live testing was
> observed directly through `databricks bundle run`'s own terminal output and
> ad-hoc SQL queries (see `docs/runbook.md`), not through any of the
> infrastructure below.

**Goal:** know the pipelines are healthy without watching them.

## 7.1 Streaming progress
Attach a `StreamingQueryListener` (or read `query.lastProgress`) to log
`inputRowsPerSecond`, `numInputRows`, and batch duration for the quote
stream. Persist to a small Delta table for trending — identical mechanism to
project 1, cloud-agnostic.

## 7.2 Pipeline-failure alerting (the Azure-native swap)
- **Azure Data Factory**: pipeline-run failure alerts via **Azure Monitor /
  Log Analytics**, the Azure-native equivalent of Airflow's
  `on_failure_callback`. An Azure Monitor alert rule on the
  `Microsoft.DataFactory/factories/pipelineruns` metric, routed to an action
  group (email/Teams/webhook).
- **Databricks Jobs**: job-level failure notifications as a backstop,
  unchanged from project 1 — this part of the stack doesn't change with the
  cloud.

## 7.3 DQ metrics as a trend
Have `validation_rules.py` also *write* each metric (row counts, rescued
rate, orphan count) to `gold.dq_metrics` with a timestamp, so a rising
rescued rate is visible as a line, not just a pass/fail — same pattern as
project 1's Phase 7, and what would have made the Phase 8 incident visible
before it tripped the gate.

## 7.4 Health dashboard
A few Databricks SQL queries: latest run status, quotes/claims ingested per
day, rescued rate over time, claims current-count vs. changes/day. Pin them
to a dashboard — on Azure this can also surface in Azure Monitor Workbooks
alongside the ADF pipeline-run metrics, giving one pane for both the
Databricks-side and orchestration-side health.

**Done when** (Track B, not yet executed): a forced ADF pipeline failure
produces an Azure Monitor alert, and the rescued-rate trend is visible on a
dashboard.
