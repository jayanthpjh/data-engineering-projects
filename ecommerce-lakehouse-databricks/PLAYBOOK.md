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

### A2. Get the code in
- Easiest: **Repos** → *Add Repo* → clone
  `https://github.com/jayanthpjh/data-engineering-projects` → the project is at
  `ecommerce-lakehouse-databricks/`.

### A3. Create the catalog + a landing Volume
In a SQL cell or notebook:
```sql
CREATE CATALOG IF NOT EXISTS ecommerce;
CREATE SCHEMA  IF NOT EXISTS ecommerce.bronze;
CREATE VOLUME  IF NOT EXISTS ecommerce.bronze.landing;
```
This gives you `/Volumes/ecommerce/bronze/landing/...` — the paths already set
under `profiles.free_edition` in `conf/pipeline_config.yaml`. Keep
`active_profile: free_edition`.

### A4. Upload the sample data to the Volume
Copy `data/sample/` into the volume so the pipelines can read it:
```python
# from a notebook, with the repo checked out
import shutil, os
base = "/Volumes/ecommerce/bronze/landing/raw"
dbutils.fs.mkdirs(f"{base}/clickstream"); dbutils.fs.mkdirs(f"{base}/orders")
dbutils.fs.mkdirs(f"{base}/reference")
# copy repo sample files (adjust the repo path shown in Repos):
repo = "/Workspace/Repos/<you>/data-engineering-projects/ecommerce-lakehouse-databricks"
for f in os.listdir(f"{repo}/data/sample/clickstream"):
    shutil.copy(f"{repo}/data/sample/clickstream/{f}", f"/Volumes/ecommerce/bronze/landing/raw/clickstream/{f}")
for f in os.listdir(f"{repo}/data/sample/orders"):
    shutil.copy(f"{repo}/data/sample/orders/{f}", f"/Volumes/ecommerce/bronze/landing/raw/orders/{f}")
```
(products.csv / users.csv: load them into `bronze.products` / `bronze.users`
once with `spark.read.csv(...).write.saveAsTable(...)`, or drop them under
`raw/reference/` and read from there.)

### A5. Run the pipelines in build order
Run these (as notebooks via `%run`, or as job tasks):
1. `src/bronze/stream_clickstream_autoloader.py`  (streaming; `availableNow`)
2. `src/bronze/batch_orders_ingest.py`            (batch)
3. `src/silver/silver_orders_cdc.py`              (CDC MERGE)
4. `src/silver/dim_products.py`, `src/silver/dim_users.py`
5. `src/silver/silver_clickstream.py`
6. `src/gold/gold_daily_sales.py`, `gold_product_performance.py`, `gold_session_funnel.py`
7. `src/dq/validation_rules.py`                   (gate)

Then re-run steps 1–3 after the *second* sample files are present to watch
schema drift hit `_rescued_data` and the CDC MERGE apply updates + a delete.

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
