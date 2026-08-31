# PLAYBOOK — Setup & Run

Unlike projects 1-2, **Track B (real Google Cloud) is the primary path**
for this project — that's the point of building it. Track A (Databricks
Free Edition, $0) is included as an optional local demo, same as always,
but it's not this project's headline result.

Every step below was live-tested against real GCP + Databricks-on-GCP
infrastructure; see `docs/runbook.md` for the real incidents hit along the
way (INC-1 through INC-3) and how each was diagnosed and fixed. Several
steps below differ from the "obvious" first approach specifically because
of what those incidents taught.

---

## Track B — Real Databricks-on-Google-Cloud + Cloud Composer (primary)

This costs money: Databricks DBUs, GCS storage, and — worth calling out
loudly — **Cloud Composer bills continuously from creation, even idle**
(roughly the cost of a small always-on environment, several hundred
dollars a month for even the smallest tier). The plan below stands
Composer up last and tears it down right after validating the DAG runs
end to end. **Set a GCP budget alert before starting.**

### B0. Prereqs
```bash
./scripts/setup_local.sh          # installs databricks CLI, gcloud CLI, python deps
cp .env.sample .env               # fill in as you go
gcloud auth login
gcloud config set project <YOUR_GCP_PROJECT_ID>
gcloud auth application-default login
```

### B1. GCP project + billing + budget alert
1. Create (or pick) a GCP project with billing enabled.
2. **Billing → Budgets & alerts → Create budget.** Set a low threshold
   (e.g. $20-50) with email alerts — this project is meant to be torn down
   promptly, not left running.
3. Enable the APIs you'll need:
```bash
gcloud services enable storage.googleapis.com composer.googleapis.com iam.googleapis.com pubsub.googleapis.com
```
(`pubsub` is needed even if you end up bypassing Unity Catalog's optional
File Events feature — see B4 — because the External Location dialog probes
for it either way.)

### B2. GCS buckets
```bash
gcloud storage buckets create gs://logistics-lakehouse-raw     --location=us-central1
gcloud storage buckets create gs://logistics-lakehouse-managed --location=us-central1
```

### B3. Databricks account + workspace on Google Cloud
This is a **separate signup from Databricks Free Edition** (which projects
1-2 used). The direct account-console route
(`accounts.gcp.databricks.com`) can fail outright with a generic login
error ("There was an error logging in. The request was invalid.") — if it
does, provision through the **GCP Marketplace** instead: search
"Databricks" in Marketplace, subscribe, and follow the workspace creation
flow from there. This also provisions (or reuses) a **Unity Catalog
metastore** for your region; each Databricks account has one metastore per
region, shared across workspaces in that region.

### B4. Unity Catalog storage access (Storage Credential + External Locations)
Unlike an AWS instance profile or Azure Managed Identity you create
yourself, a GCS **Storage Credential** in Unity Catalog is
**Databricks-managed**: creating one auto-generates its own GCP service
account (`db-uc-credential-<id>@uc-<region>.iam.gserviceaccount.com`) —
you don't supply your own SA here. Create the Storage Credential from the
workspace UI (**Catalog → External Data → Credentials**), then grant IAM
roles to *that* generated service account:

```bash
GEN_SA="db-uc-credential-<id>@uc-<region>.iam.gserviceaccount.com"   # copy from the Storage Credential's detail page

# storage.objectAdmin at bucket level is NOT enough to create an External
# Location -- it fails the storage.buckets.get permission check. Grant
# storage.admin at the PROJECT level instead:
gcloud projects add-iam-policy-binding <PROJECT_ID> \
  --member="serviceAccount:${GEN_SA}" --role="roles/storage.admin"

# Only needed if you want Unity Catalog's optional Pub/Sub-based File
# Events feature; otherwise skip and use "Force create" below.
gcloud projects add-iam-policy-binding <PROJECT_ID> \
  --member="serviceAccount:${GEN_SA}" --role="roles/pubsub.editor"
```

Then create the two **External Locations** (**Catalog → External Data →
External Locations**) pointing at `gs://logistics-lakehouse-raw/raw` and
`gs://logistics-lakehouse-managed/`. Two real gotchas here:

- GCS has no real "folder" concept — an External Location pointed at an
  empty prefix fails validation with "Path does not exist" until at least
  one object physically exists under that prefix:
  ```bash
  gcloud storage cp /dev/null gs://logistics-lakehouse-raw/raw/.placeholder
  gcloud storage cp /dev/null gs://logistics-lakehouse-managed/.placeholder
  ```
- If File Events provisioning still fails after the IAM/API steps above
  (`"File Events Read Failed"`), the dialog offers a **"Force create"**
  option — skip file events, fall back to directory listing. Fine for a
  project at this data volume; use it rather than chasing File Events
  further.

Put the generated service account email in `.env` as
`GCP_SERVICE_ACCOUNT_EMAIL` for reference.

### B5. Create the catalog, schemas, and the checkpoint Volume
```bash
databricks configure --profile logistics-gcp
# Host: your GCP workspace URL
# Token: a PAT from Settings -> Developer -> Access tokens

databricks warehouses list --profile logistics-gcp   # note a warehouse id
WAREHOUSE_ID=<paste the id>

for STMT in \
  "CREATE CATALOG IF NOT EXISTS logistics" \
  "CREATE SCHEMA IF NOT EXISTS logistics.bronze" \
  "CREATE SCHEMA IF NOT EXISTS logistics.silver" \
  "CREATE SCHEMA IF NOT EXISTS logistics.gold" \
  "CREATE VOLUME IF NOT EXISTS logistics.bronze.checkpoints"
do
  databricks api post /api/2.0/sql/statements \
    --json "{\"warehouse_id\":\"$WAREHOUSE_ID\",\"statement\":\"$STMT\",\"wait_timeout\":\"30s\"}" \
    --profile logistics-gcp
done
```
The `logistics.bronze.checkpoints` Volume is **not optional** — see
`docs/runbook.md` INC-1. Structured Streaming checkpoints/Auto Loader
schema-tracking state live there, not on the external GCS bucket, because
this workspace tier's serverless network policy blocks the raw GCS
connector checkpointing needs.

In `conf/pipeline_config.yaml`, keep `active_profile: gcp` and confirm the
`gcp` profile's `raw_root` points at real GCS but `checkpoint_root` /
`schema_root` point at `/Volumes/logistics/bronze/checkpoints/...`.

### B6. Upload the sample data to GCS
```bash
gcloud storage cp data/sample/shipments/*.json gs://logistics-lakehouse-raw/raw/shipments/
gcloud storage cp data/sample/orders/*.csv      gs://logistics-lakehouse-raw/raw/orders/
gcloud storage cp data/sample/warehouses.csv    gs://logistics-lakehouse-raw/raw/reference/warehouses.csv
gcloud storage cp data/sample/carriers.csv      gs://logistics-lakehouse-raw/raw/reference/carriers.csv
gcloud storage cp data/sample/customers.csv     gs://logistics-lakehouse-raw/raw/reference/customers.csv

gcloud storage ls gs://logistics-lakehouse-raw/raw/shipments/   # verify
```

### B7. Deploy code to the workspace
Deployed via `databricks sync` (not Databricks Repos — this project pushes
to GitHub only after live validation completes, so a Repos-based Git
connection isn't the right fit here):
```bash
databricks sync . /Workspace/Shared/logistics-lakehouse-gcp --profile logistics-gcp --full
```
The pipeline's task runner notebook needs a real notebook object, which
`sync` doesn't reliably register — import it explicitly:
```bash
databricks workspace mkdirs /Workspace/Shared/logistics-lakehouse-gcp/notebooks --profile logistics-gcp
databricks workspace import /Workspace/Shared/logistics-lakehouse-gcp/notebooks/run_task \
  --file notebooks/run_task.py --language PYTHON --format SOURCE --overwrite --profile logistics-gcp
```
Every pipeline task — batch or streaming — is submitted as a `notebook_task`
pointing at this one generic `run_task` notebook (parameterized via
`base_parameters`: `module`/`func`/`load_date`), **not** `spark_python_task`
pointing directly at `src/**/*.py`. See `docs/runbook.md` INC-1 for why.

Sanity-check on real infra before touching Cloud Composer at all:
```bash
databricks jobs submit --json @day1_batch_job.json --profile logistics-gcp
```
(`day1_batch_job.json` submits the full batch DAG as one multi-task job run
— see B8/INC-3 below for why the payload has to be shaped this way.)

### B8. Stand up Cloud Composer — last, and only for as long as you need it
```bash
# Composer requires an explicitly specified service account -- omitting
# --service-account fails with INVALID_ARGUMENT.
gcloud iam service-accounts create logistics-composer-sa \
  --display-name="Logistics Composer worker"
gcloud projects add-iam-policy-binding <PROJECT_ID> \
  --member="serviceAccount:logistics-composer-sa@<PROJECT_ID>.iam.gserviceaccount.com" \
  --role="roles/composer.worker"

gcloud composer environments create logistics-composer \
  --location us-central1 \
  --image-version composer-2-airflow-2 \
  --environment-size small \
  --service-account=logistics-composer-sa@<PROJECT_ID>.iam.gserviceaccount.com
```
This takes 20-30 minutes to provision. Once ready:
```bash
# Install the Databricks provider
gcloud composer environments update logistics-composer \
  --location us-central1 \
  --update-pypi-package apache-airflow-providers-databricks

# Airflow connection, backed by Secret Manager rather than a plaintext PAT --
# the GCP-native equivalent of "don't put secrets in the DAG". If the
# connection already exists from a prior attempt, `add` fails with
# "already exists" -- delete it first.
gcloud composer environments run logistics-composer \
  --location=us-central1 connections -- delete databricks_default
gcloud composer environments run logistics-composer \
  --location=us-central1 connections -- add databricks_default \
  --conn-type databricks --conn-host <your-workspace-url> --conn-password <PAT>

# Airflow Variable the DAG reads for the task-runner notebook path
gcloud composer environments run logistics-composer \
  --location=us-central1 variables -- set logistics_databricks_notebook_path \
  /Workspace/Shared/logistics-lakehouse-gcp/notebooks/run_task
```
Upload the DAGs to the environment's DAGs bucket:
```bash
gsutil cp airflow/dags/logistics_batch_pipeline_dag.py airflow/dags/logistics_maintenance_dag.py \
  gs://<composer-bucket>/dags/
```
(Composer polls the DAGs bucket every ~1-3 minutes — a fresh or updated DAG
doesn't appear in the UI instantly.)

**Real incident (INC-3, see `docs/runbook.md`):** `DatabricksSubmitRunOperator`'s
default payload shape (`{"notebook_task": {...}}` at the top level) is the
Jobs API's *single-task* submit format, which requires a
`job_cluster_key`/`new_cluster`/`existing_cluster_id` — none of which exist
for serverless compute. The DAG's `_notebook_task()` helper wraps every
task in a `{"tasks": [{"task_key": ..., "notebook_task": {...}}]}` shape
instead (the *multi-task* format), which is what serverless compute
actually accepts. This is already baked into
`airflow/dags/logistics_batch_pipeline_dag.py` — nothing extra to do here,
just don't "simplify" that helper back to a bare `notebook_task` dict.

### B9. Trigger it for real
```bash
gcloud composer environments run logistics-composer \
  --location=us-central1 dags trigger -- logistics_batch_pipeline

gcloud composer environments run logistics-composer \
  --location=us-central1 dags -- list-runs -d logistics_batch_pipeline
```
Or from the Airflow UI (`gcloud composer environments describe
logistics-composer --location=us-central1
--format="value(config.airflowUri)"`): unpause `logistics_batch_pipeline`
and trigger a manual run from there.

Don't trust a `state: success` DAG run alone — confirm with real row counts
across the tables the DAG actually touches:
```sql
SELECT 'bronze.order_changes' t, COUNT(*) c FROM logistics.bronze.order_changes
UNION ALL SELECT 'silver.orders', COUNT(*) FROM logistics.silver.orders
UNION ALL SELECT 'gold.order_fulfillment_summary', COUNT(*) FROM logistics.gold.order_fulfillment_summary
-- ... etc, see docs/runbook.md INC-3 for the full verification query
```

The streaming shipment-tracking pipeline is NOT part of this DAG (same
reasoning as projects 1-2 — a long-running stream doesn't belong inside a
scheduled DAG). Run it once directly against the workspace to populate
`silver.shipment_funnel_events` before triggering the batch DAG, so
`gold_daily_delivery_summary` and `gold_shipment_funnel` have something to
read:
```bash
databricks jobs submit --json '{"tasks":[{"task_key":"bronze_shipments_stream","notebook_task":{"notebook_path":"/Workspace/Shared/logistics-lakehouse-gcp/notebooks/run_task","base_parameters":{"module":"src.bronze.stream_shipments_autoloader","func":"build_stream"}}}]}' \
  --profile logistics-gcp
```

### B10. Tear Cloud Composer down
```bash
gcloud composer environments delete logistics-composer --location=us-central1
```
Confirm it's gone:
```bash
gcloud composer environments list --locations=us-central1
```
GCS buckets and the Databricks workspace can stay (storage-only cost is
low); Composer is the one piece that's expensive to leave running.

---

## Track A — Databricks Free Edition ($0, optional local demo)

Free Edition is serverless, includes Unity Catalog + Structured Streaming +
Auto Loader + Jobs, and costs nothing. Same demo path as projects 1-2, using
this project's `databricks.yml` bundle instead of Cloud Composer — useful
for a quick $0 sanity check of the code, but not this project's primary
result.

### A1. Create the workspace + CLI profile
```bash
git clone https://github.com/jayanthpjh/data-engineering-projects
cd data-engineering-projects/logistics-lakehouse-gcp
databricks configure --profile logistics-free
```

### A2. Create the catalog + a landing Volume
```bash
databricks warehouses list --profile logistics-free
WAREHOUSE_ID=<paste the id>

for STMT in \
  "CREATE CATALOG IF NOT EXISTS logistics" \
  "CREATE SCHEMA IF NOT EXISTS logistics.bronze" \
  "CREATE SCHEMA IF NOT EXISTS logistics.silver" \
  "CREATE SCHEMA IF NOT EXISTS logistics.gold" \
  "CREATE VOLUME IF NOT EXISTS logistics.bronze.landing"
do
  databricks api post /api/2.0/sql/statements \
    --json "{\"warehouse_id\":\"$WAREHOUSE_ID\",\"statement\":\"$STMT\",\"wait_timeout\":\"30s\"}" \
    --profile logistics-free
done
```
Set `active_profile: free_edition` in `conf/pipeline_config.yaml`.

### A3. Upload sample data + run
```bash
databricks fs mkdir dbfs:/Volumes/logistics/bronze/landing/raw/shipments  --profile logistics-free
databricks fs mkdir dbfs:/Volumes/logistics/bronze/landing/raw/orders    --profile logistics-free
databricks fs mkdir dbfs:/Volumes/logistics/bronze/landing/raw/reference --profile logistics-free

for f in data/sample/shipments/*.json; do
  databricks fs cp "$f" "dbfs:/Volumes/logistics/bronze/landing/raw/shipments/$(basename "$f")" --profile logistics-free
done
for f in data/sample/orders/*.csv; do
  databricks fs cp "$f" "dbfs:/Volumes/logistics/bronze/landing/raw/orders/$(basename "$f")" --profile logistics-free
done
databricks fs cp data/sample/warehouses.csv dbfs:/Volumes/logistics/bronze/landing/raw/reference/warehouses.csv --profile logistics-free
databricks fs cp data/sample/carriers.csv   dbfs:/Volumes/logistics/bronze/landing/raw/reference/carriers.csv   --profile logistics-free
databricks fs cp data/sample/customers.csv  dbfs:/Volumes/logistics/bronze/landing/raw/reference/customers.csv  --profile logistics-free

databricks bundle validate --profile logistics-free
databricks bundle deploy   --profile logistics-free
databricks bundle run logistics_track_a_build --profile logistics-free
```
