# Phase 7 — Monitoring & Alerting

**Goal:** know the pipelines are healthy without watching them.

## 7.1 Streaming progress
Attach a `StreamingQueryListener` (or read `query.lastProgress`) to log
`inputRowsPerSecond`, `numInputRows`, and batch duration for the clickstream
stream. Persist to a small Delta table for trending.

## 7.2 Job-failure alerting
- **Airflow**: `on_failure_callback` → Slack/email; SLA misses surface stuck
  runs.
- **Databricks Jobs**: job-level failure notifications as a backstop.

## 7.3 DQ metrics as a trend
Have `validation_rules.py` also *write* each metric (row counts, rescued rate,
orphan count) to `gold.dq_metrics` with a timestamp, so a rising rescued rate is
visible as a line, not just a pass/fail. This is what detects the Phase 8
incident early.

## 7.4 Health dashboard
A few Databricks SQL queries: latest run status, rows ingested/day, rescued
rate over time, orders current-count vs. changes/day. Pin them to a dashboard.

**Done when:** a forced failure produces an alert, and the rescued-rate trend
is visible on a dashboard.
