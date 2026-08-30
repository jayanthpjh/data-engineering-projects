# data-engineering-projects

A portfolio monorepo of production-shaped data engineering projects. Each
subfolder is a self-contained project with its own README, build
documentation, runnable code, and an incident runbook — built to demonstrate
real platform work, not toy demos.

## Projects

| Project | Domain | Stack | What it demonstrates |
|---|---|---|---|
| [`ecommerce-lakehouse-databricks/`](./ecommerce-lakehouse-databricks) | E-commerce clickstream + orders | Databricks (Delta Lake, Unity Catalog, Structured Streaming, Auto Loader), AWS S3, Apache Airflow | Medallion lakehouse with **two distinct pipelines** — a **streaming** ingest (Auto Loader + rescued data columns) and a **batch** ingest with **CDC** (MERGE), orchestrated by Airflow |

> Companion project (separate repo): [`fund-data-platform`](https://github.com/jayanthpjh/fund-data-platform) — the AWS Glue / PySpark / Redshift version of the same operational discipline. This repo is the **Databricks lakehouse** counterpart.

## Repository conventions
Every project here follows the same shape so they read consistently:
`README.md` (architecture + why) → `00-INDEX.md` (phased build map) →
numbered phase docs → `PLAYBOOK.md` (setup) → runnable `src/` →
`docs/runbook.md` (real incident log).
