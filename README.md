# data-engineering-projects

A portfolio monorepo of production-shaped data engineering projects. Each
subfolder is a self-contained project with its own README, build
documentation, runnable code, and an incident runbook — built to demonstrate
real platform work, not toy demos.

## Projects

| Project | Domain | Stack | What it demonstrates |
|---|---|---|---|
| [`ecommerce-lakehouse-databricks/`](./ecommerce-lakehouse-databricks) | E-commerce clickstream + orders | Databricks (Delta Lake, Unity Catalog, Structured Streaming, Auto Loader), AWS S3, Apache Airflow | Medallion lakehouse with **two distinct pipelines** — a **streaming** ingest (Auto Loader + rescued data columns) and a **batch** ingest with **CDC** (MERGE), orchestrated by Airflow. **Built and live-tested** on Databricks Free Edition. |
| [`insurance-claims-lakehouse-azure/`](./insurance-claims-lakehouse-azure) | P&C insurance quoting + claims | Azure Databricks (Delta Lake, Unity Catalog, Structured Streaming, Auto Loader), ADLS Gen2, Azure Data Factory | Same two-pipeline discipline, deliberately rebuilt on a **different cloud and domain** rather than re-skinning project 1 — the AWS/Azure contrast (storage, identity, orchestration) is the point. **Built and live-tested** on Databricks Free Edition, with the real-Azure deployment path (ADLS Gen2, Azure Data Factory) laid out in `PLAYBOOK.md`. |
| [`logistics-lakehouse-gcp/`](./logistics-lakehouse-gcp) | Logistics / supply chain (shipment tracking + order fulfillment) | Databricks on Google Cloud (Delta Lake, Unity Catalog, Structured Streaming, Auto Loader), GCS, Cloud Composer (managed Airflow) | A third cloud and domain, and this time the **real Google Cloud** deployment is the live-tested path (not Free Edition) — real GCS, a real GCP service account, and a real Cloud Composer environment that actually triggered the DAG end to end. **Built and live-tested** on real GCP; three real infrastructure/orchestration incidents hit and fixed along the way. |
| [`fund-data-platform/`](./fund-data-platform) | Fund/account transaction processing (asset management) | AWS Glue (PySpark), Amazon S3, Amazon Redshift, CloudWatch + SNS | A fourth stack entirely — AWS Glue/Redshift rather than Databricks — for a fund-transaction ETL pipeline: raw → curated S3 zones, PySpark transform + data quality (quarantine pattern), stage-then-merge Redshift load, cost-aware cluster resume/pause orchestration. **Built and live-tested** on real AWS; 11 real incidents + 1 alerting-path validation documented. |

## Repository conventions
Every project here follows the same shape so they read consistently:
`README.md` (architecture + why) → `docs/README.md` (phased build map) →
`docs/phases/` (numbered phase docs) → `PLAYBOOK.md` (setup) → runnable
`src/` → `docs/runbook.md` (incident log — real entries clearly
distinguished from illustrative ones).
