# Phase 7 — Monitoring & Alerting (designed, not built this round)

**Goal:** know the pipelines are healthy without watching them.

Unlike Phases 1-6, this phase was **not implemented** in this project's
build — Track B's live-testing budget went into standing up and validating
the real GCP infrastructure and the Composer orchestration path itself
(Phases 1-6, plus the three real incidents in `docs/runbook.md`), and
Cloud Composer's continuous billing made it a priority to tear the
environment down promptly (§B10) rather than leave it running to also
build out alerting against it. Documented here as the intended approach for
a future iteration, same honesty standard as every other claim in this
project: nothing below is claimed as live-tested.

## 7.1 Streaming progress
Attach a `StreamingQueryListener` (or read `query.lastProgress`) to the
shipment-tracking stream to log `inputRowsPerSecond`, `numInputRows`, and
batch duration. Persist to a small Delta table for trending.

## 7.2 Job-failure alerting
GCP-native equivalents of project 1's CloudWatch/SNS and project 2's Azure
Monitor path:
- **Cloud Composer**: `on_failure_callback` → a notification channel
  (email/Slack via a webhook), same mechanism as project 1's Airflow DAG,
  now GCP-managed.
- **Databricks Jobs**: job-level failure notifications as a backstop,
  independent of whether Composer itself is healthy.

## 7.3 DQ metrics as a trend
Have `validation_rules.py` also *write* each metric (row counts, rescued
rate, orphan counts) to a `gold.dq_metrics` table with a timestamp, so a
rising rescued rate is visible as a line rather than just a pass/fail —
this is what would have caught the day-2 seeded incident (`docs/runbook.md`
INC-2) as a trend rather than only as a hard failure.

## 7.4 Health dashboard
A few Databricks SQL queries pinned to a dashboard: latest run status, rows
ingested per day, rescued rate over time, current order count vs.
changes/day.

**Would be done when:** a forced failure produces a real alert, and the
rescued-rate trend is visible on a dashboard — left as the natural next
increment if this project's Composer environment is stood up again.
