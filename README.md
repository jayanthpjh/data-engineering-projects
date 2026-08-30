# data-engineering-projects

A portfolio monorepo of production-shaped data engineering projects. Each
subfolder is a self-contained project with its own README, build
documentation, runnable code, and an incident runbook — built to demonstrate
real platform work, not toy demos.

## Projects

| Project | Domain | Stack | What it demonstrates |
|---|---|---|---|
| [`ecommerce-lakehouse-databricks/`](./ecommerce-lakehouse-databricks) | E-commerce clickstream + orders | Databricks (Delta Lake, Unity Catalog, Structured Streaming, Auto Loader), AWS S3, Apache Airflow | Medallion lakehouse with **two distinct pipelines** — a **streaming** ingest (Auto Loader + rescued data columns) and a **batch** ingest with **CDC** (MERGE), orchestrated by Airflow. **Built and live-tested** on Databricks Free Edition. |
| [`insurance-claims-lakehouse-azure/`](./insurance-claims-lakehouse-azure) | P&C insurance quoting + claims | Azure Databricks (Delta Lake, Unity Catalog, Structured Streaming, Auto Loader), ADLS Gen2, Azure Data Factory | Same two-pipeline discipline, deliberately rebuilt on a **different cloud and domain** rather than re-skinning project 1 — the AWS/Azure contrast (storage, identity, orchestration) is the point. **Status: built and live-tested (Track A)** — Track B (real Azure) documented, not yet executed, same as project 1's AWS Track B. |

> Companion project (separate repo): [`fund-data-platform`](https://github.com/jayanthpjh/fund-data-platform) — the AWS Glue / PySpark / Redshift version of the same operational discipline. This repo holds the **Databricks lakehouse** counterparts, one per cloud.

## Repository conventions
Every project here follows the same shape so they read consistently:
`README.md` (architecture + why) → `docs/README.md` (phased build map) →
`docs/phases/` (numbered phase docs) → `PLAYBOOK.md` (setup) → runnable
`src/` → `docs/runbook.md` (incident log — real entries clearly
distinguished from illustrative ones).
