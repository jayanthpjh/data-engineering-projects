# PLAYBOOK — Setup & Run (two tracks)

Two ways to run this project. **Track A** is free and needs no AWS — use it to
demo the whole thing. **Track B** deploys the same code on your own AWS with
S3 + Airflow driving Databricks jobs.

---

## Track A — Databricks Free Edition ($0, no AWS)

Free Edition is serverless, includes Unity Catalog + Structured Streaming +
Auto Loader + Jobs, and costs nothing. Limits: one workspace, serverless-only,
5 concurrent job tasks, non-commercial use. All fine for this project.

### A1. Create the workspace
1. Go to the Databricks Free Edition sign-up and create an account.
2. You get one workspace with Unity Catalog already enabled (catalog `main` +
   a metastore). We'll create our own catalog `ecommerce`.

### A2. Get the code + CLI locally
Clone the repo and install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/index.html)
(v1.14+):
```bash
git clone https://github.com/jayanthpjh/data-engineering-projects
cd data-engineering-projects/ecommerce-lakehouse-databricks
databricks --version   # confirm it's installed
```
In the workspace UI: **Settings → Developer → Access tokens** → generate a
personal access token. Then configure a CLI profile:
```bash
databricks configure --profile ecom
# Host: your workspace URL (https://<...>.cloud.databricks.com)
# Token: the PAT you just generated
databricks current-user me --profile ecom   # confirms auth works
```

### A3. Create the catalog + a landing Volume
Find a SQL warehouse to run against, then create the catalog/schemas/volume
via the SQL Statement Execution API (the CLI has no dedicated subcommand for
this in v1.14, so it's a generic `api post`):
```bash
databricks warehouses list --profile ecom   # note a warehouse id
WAREHOUSE_ID=<paste the id>

for STMT in \
  "CREATE CATALOG IF NOT EXISTS ecommerce" \
  "CREATE SCHEMA IF NOT EXISTS ecommerce.bronze" \
  "CREATE SCHEMA IF NOT EXISTS ecommerce.silver" \
  "CREATE SCHEMA IF NOT EXISTS ecommerce.gold" \
  "CREATE VOLUME IF NOT EXISTS ecommerce.bronze.landing"
do
  databricks api post /api/2.0/sql/statements \
    --json "{\"warehouse_id\":\"$WAREHOUSE_ID\",\"statement\":\"$STMT\",\"wait_timeout\":\"30s\"}" \
    --profile ecom
done
```
This gives you `/Volumes/ecommerce/bronze/landing/...` — the paths already set
under `profiles.free_edition` in `conf/pipeline_config.yaml`. Keep
`active_profile: free_edition`.

### A4. Upload the sample data to the Volume
```bash
databricks fs mkdir dbfs:/Volumes/ecommerce/bronze/landing/raw/clickstream --profile ecom
databricks fs mkdir dbfs:/Volumes/ecommerce/bronze/landing/raw/orders      --profile ecom
databricks fs mkdir dbfs:/Volumes/ecommerce/bronze/landing/raw/reference  --profile ecom

for f in data/sample/clickstream/*.json; do
  databricks fs cp "$f" "dbfs:/Volumes/ecommerce/bronze/landing/raw/clickstream/$(basename "$f")" --profile ecom
done
for f in data/sample/orders/*.csv; do
  databricks fs cp "$f" "dbfs:/Volumes/ecommerce/bronze/landing/raw/orders/$(basename "$f")" --profile ecom
done
databricks fs cp data/sample/products.csv dbfs:/Volumes/ecommerce/bronze/landing/raw/reference/products.csv --profile ecom
databricks fs cp data/sample/users.csv    dbfs:/Volumes/ecommerce/bronze/landing/raw/reference/users.csv    --profile ecom

databricks fs ls dbfs:/Volumes/ecommerce/bronze/landing/raw/clickstream --profile ecom   # verify
```

### A5. Deploy and run with the Databricks Asset Bundle
The whole pipeline — all 11 tasks, wired in dependency order — is defined in
[`databricks.yml`](./databricks.yml). No manual per-notebook running needed:
```bash
databricks bundle validate --profile ecom   # sanity-checks the bundle
databricks bundle deploy   --profile ecom   # uploads code + creates/updates the job
databricks bundle run ecommerce_track_a_build --profile ecom   # runs it end to end
```
This runs, in order: `bronze_orders_ingest`, `bronze_clickstream_stream`,
`bronze_reference_ingest` → `silver_orders_cdc`, `silver_dim_products`,
`silver_dim_users`, `silver_clickstream_sessions` → `gold_daily_sales`,
`gold_product_performance`, `gold_session_funnel` → `data_quality_gate`.
Job progress is also visible in **Workflows** in the workspace UI.

Then add the "day 3" and "day 4" sample files
(`data/sample/clickstream/events_2026_07_31.json`,
`events_2026_08_01.json`) with the same `fs cp` pattern and rerun — this is
the guided path through the seeded schema-drift incident and its recovery;
see [`docs/phases/08-phase8-incident-and-wrapup.md`](./docs/phases/08-phase8-incident-and-wrapup.md)
and [`docs/runbook.md`](./docs/runbook.md) (INC-5 through INC-8) for exactly
what to expect and why.

---

## Track B — Real Databricks-on-AWS (your account)

Same code, `active_profile: aws`, reading/writing S3. This costs money (DBUs +
EC2); a 14-day trial covers the initial build. **Set an AWS budget alert
first.**

### B0. Prereqs
```bash
./scripts/setup_local.sh          # installs databricks CLI, aws CLI, python deps
cp .env.sample .env               # fill in as you go
aws sts get-caller-identity       # confirm AWS creds -> AWS_ACCOUNT_ID
```

### B1. S3 zones
```bash
aws s3 mb s3://ecom-lakehouse-raw      --region $AWS_REGION
aws s3 mb s3://ecom-lakehouse-managed  --region $AWS_REGION
aws s3 cp data/sample/clickstream/ s3://ecom-lakehouse-raw/raw/clickstream/ --recursive
aws s3 cp data/sample/orders/      s3://ecom-lakehouse-raw/raw/orders/      --recursive
```

### B2. IAM instance profile the cluster assumes
The cluster reads/writes S3 through an **instance profile** (not your user
keys). Trust policy + access policy are in `infra/`.
```bash
aws iam create-role --role-name ecom-lakehouse-role \
  --assume-role-policy-document file://infra/instance-profile-trust-policy.json
aws iam put-role-policy --role-name ecom-lakehouse-role \
  --policy-name ecom-s3-access --policy-document file://infra/s3-iam-policy.json
aws iam create-instance-profile --instance-profile-name ecom-lakehouse-ip
aws iam add-role-to-instance-profile --instance-profile-name ecom-lakehouse-ip \
  --role-name ecom-lakehouse-role
```
Register the instance profile ARN in Databricks: *Admin Settings → Instance
profiles → Add*. Put the ARN in `.env` as `INSTANCE_PROFILE_ARN`.

### B3. Point the code at S3
In `conf/pipeline_config.yaml` set `active_profile: aws` and confirm the S3
paths under `profiles.aws` match your buckets.

### B4. Create Databricks Jobs
Create one multi-task job that mirrors the DAG (ingest → cdc → dims → gold →
dq), attaching the instance profile to the job cluster. Note the job IDs into
`.env` (`DATABRICKS_BATCH_JOB_ID`, `DATABRICKS_MAINTENANCE_JOB_ID`).

### B5. Wire Airflow
```bash
pip install -r requirements.txt
airflow db migrate
# Connection: Admin -> Connections -> add `databricks_default`
#   Conn Type: Databricks, Host: $DATABRICKS_HOST, Password: $DATABRICKS_TOKEN
airflow variables set ecom_databricks_repo_path /Repos/ecom/ecommerce-lakehouse-databricks
airflow variables set ecom_databricks_cluster_id <cluster-id>   # or leave unset to use job clusters
airflow variables set ecom_databricks_warehouse_id $DATABRICKS_WAREHOUSE_ID
cp airflow/dags/*.py $AIRFLOW_HOME/dags/
airflow dags list        # confirm ecommerce_batch_pipeline + ecommerce_maintenance appear
```
Trigger `ecommerce_batch_pipeline` and watch it drive the Databricks tasks.

### B6. Cost hygiene
- Use SPOT + auto-termination on the job cluster.
- Keep the streaming job on `availableNow` (Airflow/scheduled micro-batches)
  rather than always-on while developing.
- Tear down: stop jobs, delete the cluster, `aws s3 rb --force`, delete the
  instance profile/role when done.
