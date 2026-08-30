# Phase 6 — Orchestration with Airflow

**Goal:** drive the batch + CDC pipeline and maintenance from Airflow, modeling
dependencies as a DAG. Code: `airflow/dags/`

## Why Airflow drives batch but not the stream
The clickstream stream runs continuously as a supervised Databricks job.
Airflow schedules the **batch** side (orders CDC → dims → gold → DQ) and the
**maintenance** work. Wrapping a long-running stream inside a daily DAG is an
anti-pattern (the task would never "finish").

## 6.1–6.3 Build the DAG
`ecommerce_batch_pipeline` uses `DatabricksSubmitRunOperator` (Databricks
provider) — one task per stage:
```
bronze_orders_ingest -> silver_orders_cdc -> [dim_products, dim_users]
   -> gold_daily_sales, gold_product_performance -> data_quality_gate
```
Each task submits a `spark_python_task` pointing at the repo file, on a job
cluster (or an existing cluster via the `ecom_databricks_cluster_id` Variable).

## 6.4 Retries / timeouts / SLAs
`retries=2` with exponential backoff for infra flakiness; the DQ gate overrides
`retries=0`. Add `execution_timeout` / `sla` per task as needed.

## 6.5 Separate maintenance DAG
`ecommerce_maintenance` runs weekly, executing `sql/maintenance/optimize_vacuum.sql`
through a SQL warehouse (`DatabricksSqlOperator`). Kept separate so a VACUUM
failure never looks like a pipeline failure.

## Connection setup
`databricks_default` connection (host + PAT), plus Airflow Variables for repo
path / cluster / warehouse. Full steps in `PLAYBOOK.md` §B5.

**Done when:** `airflow dags list` shows both DAGs and a manual trigger of
`ecommerce_batch_pipeline` runs the tasks in order with the DQ gate last.
