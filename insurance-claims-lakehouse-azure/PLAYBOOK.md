# PLAYBOOK — Setup & Run (two tracks)

Two ways to run this project. **Track A** is free and needs no Azure — use it
to demo the whole thing. **Track B** deploys the same code on real Azure, with
ADLS Gen2 + Azure Data Factory driving Databricks jobs.

---

## Track A — Databricks Free Edition ($0, no Azure)

Free Edition is serverless, includes Unity Catalog + Structured Streaming +
Auto Loader + Jobs, and costs nothing. Limits: one workspace, serverless-only,
5 concurrent job tasks, non-commercial use. All fine for this project.

### A1. Create the workspace
1. Go to the Databricks Free Edition sign-up and create an account.
2. You get one workspace with Unity Catalog already enabled (catalog `main` +
   a metastore). We'll create our own catalog `insurance`.

### A2. Get the code + CLI locally
Clone the repo and install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/index.html)
(v1.14+):
```bash
git clone https://github.com/jayanthpjh/data-engineering-projects
cd data-engineering-projects/insurance-claims-lakehouse-azure
databricks --version   # confirm it's installed
```
In the workspace UI: **Settings → Developer → Access tokens** → generate a
personal access token. Then configure a CLI profile:
```bash
databricks configure --profile insure
# Host: your workspace URL (https://<...>.cloud.databricks.com)
# Token: the PAT you just generated
databricks current-user me --profile insure   # confirms auth works
```

### A3. Create the catalog + a landing Volume
Find a SQL warehouse to run against, then create the catalog/schemas/volume
via the SQL Statement Execution API (the CLI has no dedicated subcommand for
this in v1.14, so it's a generic `api post`). `sql/ddl/01_create_catalog_schemas.sql`
and `sql/ddl/02_create_tables.sql` document the same DDL if you'd rather run
it by hand in a SQL editor.
```bash
databricks warehouses list --profile insure   # note a warehouse id
WAREHOUSE_ID=<paste the id>

for STMT in \
  "CREATE CATALOG IF NOT EXISTS insurance" \
  "CREATE SCHEMA IF NOT EXISTS insurance.bronze" \
  "CREATE SCHEMA IF NOT EXISTS insurance.silver" \
  "CREATE SCHEMA IF NOT EXISTS insurance.gold" \
  "CREATE VOLUME IF NOT EXISTS insurance.bronze.landing"
do
  databricks api post /api/2.0/sql/statements \
    --json "{\"warehouse_id\":\"$WAREHOUSE_ID\",\"statement\":\"$STMT\",\"wait_timeout\":\"30s\"}" \
    --profile insure
done
```
This gives you `/Volumes/insurance/bronze/landing/...` — the paths already set
under `profiles.free_edition` in `conf/pipeline_config.yaml`. Keep
`active_profile: free_edition`.

### A4. Upload the sample data to the Volume
```bash
databricks fs mkdir dbfs:/Volumes/insurance/bronze/landing/raw/quotes     --profile insure
databricks fs mkdir dbfs:/Volumes/insurance/bronze/landing/raw/claims     --profile insure
databricks fs mkdir dbfs:/Volumes/insurance/bronze/landing/raw/reference --profile insure

for f in data/sample/quotes/*.json; do
  databricks fs cp "$f" "dbfs:/Volumes/insurance/bronze/landing/raw/quotes/$(basename "$f")" --profile insure
done
for f in data/sample/claims/*.csv; do
  databricks fs cp "$f" "dbfs:/Volumes/insurance/bronze/landing/raw/claims/$(basename "$f")" --profile insure
done
databricks fs cp data/sample/products.csv      dbfs:/Volumes/insurance/bronze/landing/raw/reference/products.csv      --profile insure
databricks fs cp data/sample/agents.csv        dbfs:/Volumes/insurance/bronze/landing/raw/reference/agents.csv        --profile insure
databricks fs cp data/sample/policyholders.csv dbfs:/Volumes/insurance/bronze/landing/raw/reference/policyholders.csv --profile insure

databricks fs ls dbfs:/Volumes/insurance/bronze/landing/raw/quotes --profile insure   # verify
```

### A5. Deploy and run with the Databricks Asset Bundle
The whole pipeline — all 12 tasks, wired in dependency order — is defined in
[`databricks.yml`](./databricks.yml). No manual per-notebook running needed:
```bash
databricks bundle validate --profile insure   # sanity-checks the bundle
databricks bundle deploy   --profile insure   # uploads code + creates/updates the job
databricks bundle run insurance_track_a_build --profile insure   # runs it end to end
```
This runs, in order: `bronze_quotes_stream`, `bronze_claims_ingest`,
`bronze_reference_ingest` → `silver_claims_cdc`, `silver_dim_products`,
`silver_dim_agents`, `silver_dim_policyholders`, `silver_quote_funnel` →
`gold_daily_bind_summary`, `gold_claims_summary`, `gold_quote_to_bind_funnel`
→ `data_quality_gate`. Job progress is also visible in **Workflows** in the
workspace UI.

Then add the "day 2" sample files already seeded with a schema-drift scenario
(new `channel`/`rider_code` fields and a bad `"premium_estimate":"TBD"` value
in `data/sample/quotes/events_2026_08_02.json`) with the same `fs cp` pattern
and rerun — this is the guided path through the rescued-column and DQ-gate
behavior. `docs/runbook.md` (once populated from a live run) documents exactly
what to expect and why, following the same real-incident discipline used in
`ecommerce-lakehouse-databricks`.

---

## Track B — Real Databricks-on-Azure (your account)

Same code, `active_profile: azure`, reading/writing ADLS Gen2, orchestrated by
Azure Data Factory instead of the Asset Bundle job. This costs money (DBUs +
Azure storage/ADF); a trial subscription covers the initial build. **Set an
Azure budget alert first.**

> **Status: documented, not yet executed** — same discipline as
> `ecommerce-lakehouse-databricks`'s Track B (AWS), which was written up but
> never actually run. Track A is validated live first; Track B is the
> real-cloud reference for anyone who wants to take it further.

### B0. Prereqs
```bash
./scripts/setup_local.sh          # installs databricks CLI, az CLI, python deps
cp .env.sample .env               # fill in as you go
az login && az account show       # confirm Azure creds -> AZURE_SUBSCRIPTION_ID
```

### B1. ADLS Gen2 zones
```bash
az group create --name insclaimslake-rg --location eastus
az storage account create --name insclaimslake --resource-group insclaimslake-rg \
  --sku Standard_LRS --kind StorageV2 --hierarchical-namespace true
az storage container create --account-name insclaimslake --name raw
az storage container create --account-name insclaimslake --name managed

az storage blob upload-batch -d raw/raw/quotes --account-name insclaimslake -s data/sample/quotes
az storage blob upload-batch -d raw/raw/claims --account-name insclaimslake -s data/sample/claims
```

### B2. Managed Identity the cluster assumes
The cluster reads/writes ADLS Gen2 through a **Databricks Access Connector
(Managed Identity)** (not your user credentials) — the Azure equivalent of
project 1's AWS instance profile. Notes on the role assignment + connector
setup are in `infra/`.
```bash
az databricks access-connector create --name insclaimslake-connector \
  --resource-group insclaimslake-rg --location eastus --identity-type SystemAssigned

az role assignment create --assignee <connector-principal-id> \
  --role "Storage Blob Data Contributor" \
  --scope /subscriptions/$AZURE_SUBSCRIPTION_ID/resourceGroups/insclaimslake-rg/providers/Microsoft.Storage/storageAccounts/insclaimslake
```
Register the Access Connector as an external location / storage credential in
Unity Catalog (**Catalog → External Data → Credentials**). Put the resource ID
in `.env` as `ACCESS_CONNECTOR_ID`.

### B3. Point the code at ADLS Gen2
In `conf/pipeline_config.yaml` set `active_profile: azure` and confirm the
`abfss://` paths under `profiles.azure` match your storage account.

### B4. Create Databricks Jobs
Create one multi-task job that mirrors the DAG (ingest → cdc → dims → gold →
dq), same task list as `databricks.yml`'s Track A bundle, with the cluster
attached to the Access Connector. Note the job ID into `.env`
(`DATABRICKS_JOB_ID`).

### B5. Wire Azure Data Factory
```
adf/linked_services/databricks_linked_service.json   # ADF -> Databricks workspace, PAT or MSI auth
adf/pipelines/insurance_claims_pipeline.json          # calls the job via a Databricks activity
adf/triggers/daily_schedule_trigger.json              # daily schedule, Azure equivalent of Airflow's DAG schedule
```
Deploy these via the ADF UI (**Author → import from JSON**) or `az datafactory
pipeline create` / `az datafactory trigger create`. This is the real
divergence from project 1: Airflow's DAGs/operators become ADF's
pipelines/activities/triggers, but Unity Catalog, Delta Lake, Auto Loader, and
Structured Streaming underneath are unchanged.

### B6. Cost hygiene
- Use job clusters with auto-termination, not an always-on interactive cluster.
- Keep the streaming task on `availableNow` (ADF-triggered micro-batches)
  rather than always-on while developing.
- Tear down: stop the ADF triggers, delete the job, `az storage account
  delete`, delete the Access Connector + role assignment when done.
