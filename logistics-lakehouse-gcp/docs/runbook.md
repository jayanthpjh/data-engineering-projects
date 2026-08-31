# Runbook — Real Incidents (logistics-lakehouse-gcp, Track B)

Real incidents encountered live-testing against the actual Databricks-on-Google-Cloud
workspace, in the order they happened. Same discipline as
`ecommerce-lakehouse-databricks` and `insurance-claims-lakehouse-azure`: every entry
below is a real failure with real evidence (exact error text, real commands, real
query output), not a hypothetical.

---

## INC-1: Serverless network policy blocks Structured Streaming checkpoints on external GCS

**Symptom**

The bronze shipment-tracking stream (`src/bronze/stream_shipments_autoloader.py`,
Auto Loader + Structured Streaming) failed on every attempt with:

```
[CANNOT_LOAD_CHECKPOINT_FILE_MANAGER.ERROR_LOADING_CLASS] Error loading streaming
checkpoint file manager for path=gs://logistics-lakehouse-managed/_schemas/shipments/_schemas.
...
Caused by: java.io.IOException: Error getting access token from metadata server at:
http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/token
...
<Error><Code>AccessDenied</Code>
<Message>Access to storage destination is denied because of serverless network policy</Message></Error>
```

**Diagnosis**

The task ran as a job on serverless compute (the only compute type this workspace
tier allows -- a plain `new_cluster` job submission is rejected outright with
`Error: Only serverless compute is supported in the workspace`). The initial
hypothesis was that the network policy blocked *all* serverless job compute from
reaching external GCS:

1. Ruled out plain read access: `LIST 'gs://logistics-lakehouse-raw/raw/shipments/'`
   via the SQL warehouse succeeded, and `dbutils.fs.ls(...)` in an interactive
   serverless notebook also succeeded -- so external-bucket reads work fine from
   *some* code paths.
2. Hypothesized the block was specific to `spark_python_task`-type job runs (vs.
   `notebook_task`). Tested a `notebook_task` running the exact same
   `dbutils.fs.ls(...)` call via `jobs submit` -- succeeded. Looked like confirmation.
3. Wrapped the real pipeline code (`build_stream()`) in a `notebook_task` via a
   generic parameterized wrapper notebook (`notebooks/run_task.py`) and reran it
   against the real checkpoint path -- **still failed with the identical error**,
   disproving the task-type hypothesis.
4. Compared the two "successful read" cases against the failure: both successes
   (`SQL LIST`, `dbutils.fs.ls`) go through Databricks' Unity-Catalog-credentialed
   access layer (`CredentialScopeFileSystem` -> `SAM` -> the registered UC Storage
   Credential). The failure's stack trace showed Structured Streaming's checkpoint
   manager (`DatabricksCheckpointFileManager`, used for both the offset/commit log
   and Auto Loader's schema-tracking log) instantiating a **raw Hadoop GCS
   connector directly** (`GoogleHadoopFileSystemBase` / `LokiGCFS`), which
   authenticates via the VM's **default GCE instance metadata service account**
   token endpoint -- a completely different, non-UC-credentialed code path.

**Root cause**

This workspace's default serverless network policy blocks direct calls to the GCE
instance metadata server (`169.254.169.254`) from serverless compute -- a reasonable
security default (it's the same category of protection that stops metadata-server
credential theft / SSRF on shared multi-tenant compute). Structured Streaming's
checkpoint file manager doesn't route through Unity Catalog's credential-vested
storage access; it falls back to the raw GCS Hadoop connector, which tries to fetch
credentials from that blocked metadata endpoint -- regardless of whether the task is
submitted as `spark_python_task` or `notebook_task`, and regardless of IAM
permissions on the service account (both `db-uc-credential-...` service account
IAM roles were already correct; this was never a permissions problem).

**Why it couldn't be fixed by changing the network policy**

Attempted to view/edit the workspace's `default-policy` network policy (to
explicitly allow storage access) via both the account console
(`accounts.gcp.databricks.com`) and the workspace admin settings. Both attempts to
save a change returned:

```
Failed to update workspace
PERMISSION_DENIED: Feature cannot be accessed. Account <id> does not have one of
required pricing tier(s) ENTERPRISE, DEDICATED, OEM_CORE.
```

Network policy customization is gated to Enterprise/Dedicated/OEM tiers; this
GCP-Marketplace-provisioned workspace is on a lower tier, so the policy itself is
not editable from this account.

**Resolution**

Stopped trying to make the raw external bucket reachable for checkpoints, and
instead moved checkpoint + Auto Loader schema-tracking state onto **Unity
Catalog-managed storage** (a UC Volume), which stays entirely inside Databricks'
own storage layer and never invokes the raw Hadoop GCS connector -- the exact
pattern the project's `free_edition` profile already used for its Volume paths.
Raw landing data stays on the real external GCS bucket (`gs://logistics-lakehouse-raw/raw`),
since plain reads against it are confirmed to work.

```sql
CREATE VOLUME IF NOT EXISTS logistics.bronze.checkpoints;
```

`conf/pipeline_config.yaml`, `profiles.gcp`:
```yaml
raw_root: gs://logistics-lakehouse-raw/raw                       # unchanged -- real GCS, reads work
checkpoint_root: /Volumes/logistics/bronze/checkpoints/_checkpoints   # was gs://logistics-lakehouse-managed/_checkpoints
schema_root: /Volumes/logistics/bronze/checkpoints/_schemas           # was gs://logistics-lakehouse-managed/_schemas
```

Re-ran the identical job (`notebook_task` -> `run_task.py` -> `build_stream()`) with
no other change -- **`result_state: SUCCESS`**, `execution_duration: 92000` ms, job
run id `1048367351513236`.

**Lasting side effect: `notebooks/run_task.py`**

Independent of the checkpoint fix, task submission stayed on `notebook_task`
rather than reverting to `spark_python_task`, via a single generic wrapper
notebook (`notebooks/run_task.py`) parameterized by `module`/`func`/`load_date`
widgets, imported once via `databricks workspace import` and referenced by every
task with different `base_parameters`. This wasn't strictly required to fix INC-1
(the checkpoint fix alone would have also worked with `spark_python_task`), but
it's kept because it was already built and validated, and it adds a layer of
insulation against `spark_python_task`-specific restrictions on this tier if any
turn up later. The Cloud Composer DAG (`airflow/dags/logistics_batch_pipeline_dag.py`)
needs the equivalent update before B8 -- its `_spark_python_task()` helper and
`spark_python_task` job specs should become `notebook_task` specs pointing at
`run_task` with matching `base_parameters`, before it's ever run for real.

---

## INC-2: DQ gate correctly blocked day-2's seeded bad `temperature_c` value

**Symptom**

`data_quality_gate` failed on the day-2 pipeline run:

```
ValueError: Data quality failed: shipment_rescued_rate
```

**Evidence**

Day 2's shipment sample data (`data/sample/shipments/events_2026_08_02.json`) was
deliberately seeded with one malformed event (`evt_3009`, `"temperature_c":"ERR"`,
a string where a number is expected) alongside a harmless schema-drift field
(`customs_status`, a new field Auto Loader's `mergeSchema`/schema evolution absorbs
without incident). Queried the latest ingest batch directly:

```sql
SELECT event_id, event_type, temperature_c, _rescued_data, _ingest_ts
FROM logistics.bronze.shipment_events
WHERE _ingest_ts = (SELECT max(_ingest_ts) FROM logistics.bronze.shipment_events)
ORDER BY event_id;
```

5 rows in the latest batch; `evt_3009` has `temperature_c = NULL` and
`_rescued_data = {"temperature_c":"ERR","_file_path":"gs://logistics-lakehouse-raw/raw/shipments/events_2026_08_02.json"}`
-- the bad value was captured, not silently dropped or corrupted. Rescued rate for
this batch = 1/5 = **20%**, against the `shipment_rescued_rate` check's 5% default
threshold in `src/dq/validation_rules.py`.

**Root cause / resolution**

Not a bug -- `cloudFiles.schemaHints = "temperature_c DOUBLE"` in
`src/bronze/stream_shipments_autoloader.py` forces a genuine type-cast failure on
`evt_3009`'s string value, Auto Loader's `rescuedDataColumn` captures it instead of
dropping or crashing, and the DQ gate correctly blocked this batch from propagating
because the rescued rate exceeded threshold. This is the intended "observe-then-
enforce" behavior, same design as `ecommerce-lakehouse-databricks` and
`insurance-claims-lakehouse-azure`. Confirms the DQ gate works correctly against a
real seeded failure on real GCP infrastructure, not just in local validation.

Next: day 3's sample data is clean (no drift, no bad values) -- rerunning the
pipeline with day 3 landed is expected to pass, demonstrating that the rescued-rate
check is scoped to the **latest batch only** (`MAX(_ingest_ts)`), not the table's
entire lifetime history, so one bad day doesn't permanently block the pipeline
after the underlying data quality issue is gone.

## Design Note: streaming watermark lag confirmed live (same pattern as project 2)

`silver_shipment_funnel.py` aggregates with `withWatermark("event_ts", "2 hours")` +
`window("event_ts", "30 minutes")`. After day 1 alone (one streaming batch),
`silver.shipment_funnel_events` had **0 rows** even though the job reported
`SUCCESS` and bronze had 6 clean events -- not a bug, just Spark correctly
withholding a window's output until a *later* batch's data proves the watermark
has passed that window's end. After day 3 landed (three cumulative batches: day 1
clean, day 2 with the seeded rescue, day 3 clean), the same table showed **8 rows**,
2 with `did_deliver=1`, `max_temp=21.0` -- confirming the emit-on-later-batch
behavior live on real GCP infrastructure, the same pattern already proven three
times over in `insurance-claims-lakehouse-azure`'s quote funnel (3/6 -> 5/6 -> 6/6
quotes emitted across three live runs).

---

## INC-3: `DatabricksSubmitRunOperator` single-task payload rejected on serverless

**Symptom**

The first real run of `logistics_batch_pipeline` via Cloud Composer failed on
`bronze_orders_ingest` (and every other task) with:

```
airflow.providers.databricks.exceptions.DatabricksApiError: Response:
{"error_code":"INVALID_PARAMETER_VALUE","message":"One of job_cluster_key,
new_cluster, or existing_cluster_id must be specified. For serverless compute,
please use multi-task with tasks array instead.","details":[...]}, Status Code: 400
```

Task retried twice (per `default_args`), failed identically both times.

**Diagnosis**

The DAG's `_notebook_task()` helper built a request body shaped like:
```python
{"notebook_task": {"notebook_path": ..., "base_parameters": {...}}}
```
This is the Jobs API's **single-task submit** format (top-level `notebook_task`
key, no `tasks` array) -- and that format requires one of
`job_cluster_key`/`new_cluster`/`existing_cluster_id`, none of which apply to
serverless compute. Every manual CLI validation run all session
(`day1_batch_job.json` etc, days 1/3/4) had instead used the **multi-task**
shape -- a top-level `"tasks": [...]` array -- which is why those worked
without ever hitting this. The gap only surfaced once Composer actually
submitted a run through `DatabricksSubmitRunOperator`'s default single-task
payload shape.

**Root cause**

`DatabricksSubmitRunOperator`'s `json` parameter is passed straight through
as the Jobs API request body. Building it as a bare `notebook_task` dict
(no `tasks` wrapper) produces a request the API only accepts when a
job-cluster/new-cluster/existing-cluster field is also present -- which
serverless never has. Wrapping the same task in a one-element `tasks` array
switches the request into the shape serverless compute actually accepts.

**Resolution**

`_notebook_task()` now takes a `task_key` and returns
`{"tasks": [{"task_key": ..., "notebook_task": {...}}]}` instead of a bare
`notebook_task` dict; every call site updated to pass a `task_key` matching
its Airflow `task_id`. Re-deployed via `gsutil cp` to the Composer DAGs
bucket, re-triggered -- **`state: success`**, run
`manual__2026-08-31T07:30:13+00:00`, 07:30:13 -> 07:35:08 (real elapsed
~5 min). Verified with real row counts immediately after, not just DAG
state: `bronze.order_changes=8`, `bronze.customers=4`,
`bronze.warehouses=3`, `bronze.carriers=3`, `silver.orders=3` (CDC-deduped
from the 8 change events, expected), `silver.dim_warehouses=3`,
`silver.dim_carriers=3`, `silver.dim_customers=4`,
`gold.order_fulfillment_summary=3`, `gold.daily_delivery_summary=3`,
`gold.shipment_funnel=3` -- every table in the DAG's path non-zero,
confirming a genuine end-to-end run through Composer, not just a
green DAG state.
