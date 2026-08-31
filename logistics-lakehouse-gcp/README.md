# Logistics & Supply Chain Lakehouse on Databricks + GCP

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4)](https://delta.io/)
[![Structured Streaming](https://img.shields.io/badge/Structured%20Streaming-Auto%20Loader-informational)](https://docs.databricks.com/en/structured-streaming/index.html)
[![Cloud Composer](https://img.shields.io/badge/Cloud%20Composer-Airflow-4285F4?logo=googlecloud&logoColor=white)](https://cloud.google.com/composer)
[![GCS](https://img.shields.io/badge/Cloud%20Storage-4285F4?logo=googlecloud&logoColor=white)](https://cloud.google.com/storage)
[![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-governance-6E56CF)](https://www.databricks.com/product/unity-catalog)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](../ecommerce-lakehouse-databricks/LICENSE)

> **Status: live-tested on real GCP.** Both pipelines, all three
> transformation layers, the data-quality gate, and the Cloud Composer
> orchestration DAG have been built and run end to end against a real
> Google Cloud project and a real Databricks-on-Google-Cloud workspace —
> not just Free Edition, and not just a documented-but-unexecuted Track B
> like projects 1-2's. Three real incidents were hit and fixed along the
> way; see [`docs/runbook.md`](./docs/runbook.md) for the full writeups
> and [`PLAYBOOK.md`](./PLAYBOOK.md) for the exact steps that actually
> worked. Cloud Composer has since been torn down (§10) to stop its
> continuous billing — the DAG code and everything else stays as the
> live-tested proof.

The third project in this portfolio: same core discipline — **Delta Lake
medallion architecture, Unity Catalog governance, one streaming pipeline
with a rescued-data safety net, one batch pipeline with CDC via MERGE** —
proven twice already (AWS/Airflow, then Azure/ADF), now rebuilt a third
time on a **third cloud** (GCP), a **third domain** (logistics), and
orchestrated by **Cloud Composer** (managed Airflow) — bringing the
orchestration story full circle: the same DAG paradigm as project 1, but
cloud-managed instead of self-hosted, standing next to ADF's genuine
paradigm swap in project 2.

---

## 1. Why this domain, why GCP

**Why logistics/supply chain:** a third genuinely different data shape from
the first two. E-commerce (project 1) is clickstream + orders; insurance
(project 2) is quote funnels + claims; logistics is **shipment tracking
events** (physical-world telemetry: scans, IoT cold-chain sensors, carrier
handoffs) plus **order fulfillment** as the change-feed side. The domains
share nothing except the two-pipeline shape — which is the point: the
pattern is what travels, not the data.

**Why GCP, and why Track B this time:** projects 1 and 2 both proved the
code out on Databricks Free Edition first and left the real-cloud track
(Track B) as a documented-but-unexecuted deployment guide. This project
flips that: the goal is an actual live-tested run against a real Google
Cloud project — real GCS, a real GCP service account, a real Databricks-on-
Google-Cloud workspace, and a real Cloud Composer environment actually
triggering the jobs. That's a meaningfully different (and more expensive,
and slower to set up) exercise than Free Edition, and worth doing once to
have that story too.

---

## 2. The domain, concretely

Two data shapes, same as every project in this portfolio:
- **Shipment tracking events** (streaming): a shipment emits a scan event
  every time it changes hands or state — label created, picked up, in
  transit, out for delivery, delivered, or an exception (damaged, delayed,
  lost). Carriers and warehouse scanners add fields without warning
  (a new carrier integration, a cold-chain sensor's `temperature_c`
  reading) — same schema-drift shape as clickstream/quote events in
  projects 1-2.
- **Order fulfillment** (batch CDC): an order moves through a lifecycle
  (`CREATED` → `PICKED` → `PACKED` → `SHIPPED` → `DELIVERED` /
  `RETURNED` / `CANCELLED`), delivered daily as a change feed with I/U/D
  op codes — same shape as orders (project 1) / claims (project 2).

---

## 3. Architecture Overview

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        S1["Shipment scan events<br/>JSON, continuous"]
        S2["Order fulfillment change feed<br/>CSV/JSON, daily batch"]
        S3ref["warehouses.csv / carriers.csv / customers.csv<br/>reference dims"]
    end

    subgraph GCS["Google Cloud Storage (raw landing)"]
        R1["gs://.../raw/shipments/"]
        R2["gs://.../raw/orders/"]
        R3["gs://.../raw/reference/"]
    end

    subgraph BRZ["Bronze (Delta, raw+rescued)"]
        B1["bronze.shipment_events<br/>+ _rescued_data"]
        B2["bronze.order_changes<br/>raw CDC feed"]
        B3["bronze.warehouses / carriers / customers"]
    end

    subgraph SLV["Silver (clean, conformed, current-state)"]
        V1["silver.shipment_funnel_events"]
        V2["silver.orders<br/>CDC MERGE -> current state"]
        V3["silver.dim_warehouses / dim_carriers / dim_customers"]
    end

    subgraph GLD["Gold (serving)"]
        G1["gold.daily_delivery_summary"]
        G2["gold.order_fulfillment_summary"]
        G3["gold.shipment_funnel"]
    end

    S1 --> R1 --> B1
    S2 --> R2 --> B2
    S3ref --> R3 --> B3
    B1 -->|Structured Streaming| V1
    B2 -->|MERGE / CDC| V2
    B3 --> V3
    V1 --> G1
    V1 --> G3
    V2 --> G2
    V3 --> G1
    V3 --> G2

    CC["Cloud Composer (Airflow)"] -.orchestrates batch + maintenance.-> B2
    CC -.triggers.-> V2
    CC -.OPTIMIZE / VACUUM.-> GLD
```

**How to read it:** identical shape to projects 1 and 2 — bronze → silver
→ gold, streaming supervised separately from batch. The boxes that changed
are the storage layer (GCS instead of ADLS Gen2/S3) and the orchestrator
(Cloud Composer/Airflow instead of ADF — a return to Airflow's DAG
paradigm, this time GCP-managed).

---

## 4. The Two Pipelines, Side by Side

| | **Pipeline A — Shipment Tracking** | **Pipeline B — Order Fulfillment** |
|---|---|---|
| Processing model | **Streaming** (Structured Streaming) | **Batch** (daily) |
| Ingest tool | **Auto Loader** (`cloudFiles`) | `spark.read` / `COPY INTO` |
| Source shape | Semi-structured JSON, drifting schema (new carrier fields, IoT sensor readings) | Structured change feed w/ op codes (order lifecycle) |
| Signature technique | **Rescued data column** + schema evolution | **CDC via `MERGE INTO`** |
| Trigger | `availableNow` (demo) / continuous (prod) | Cloud Composer scheduled DAG, `@daily` |
| Failure stance | Never drop a field; quarantine to `_rescued_data` | Never corrupt current order status; stage-then-merge |
| Output | `silver.shipment_funnel_events` | `silver.orders` (current-state mirror) |

---

## 5. Data Flow — Order Fulfillment CDC, step by step

```mermaid
sequenceDiagram
    participant Src as Order management system
    participant GCS as GCS raw/orders
    participant Brz as bronze.order_changes
    participant Slv as silver.orders
    participant CC as Cloud Composer (Airflow)

    CC->>GCS: (upstream) daily order change file lands
    CC->>Brz: run batch_orders_ingest (append raw changes)
    Brz->>Brz: keep every change row (op = I/U/D, _change_ts, status)
    CC->>Slv: run silver_orders_cdc
    Slv->>Brz: read only NEW changes (by batch/watermark)
    Slv->>Slv: dedup to latest change per order_id (row_number)
    Slv->>Slv: MERGE: match on order_id<br/>WHEN MATCHED AND op='D' THEN DELETE<br/>WHEN MATCHED THEN UPDATE<br/>WHEN NOT MATCHED AND op<>'D' THEN INSERT
    Slv-->>CC: current-state orders table, idempotent & rerunnable
```

---

## 6. Tech Stack: What, Why, and the Azure → GCP Mapping

| Layer | GCP service | Azure equivalent (project 2) | Why the swap is mostly mechanical |
|---|---|---|---|
| Storage | **Google Cloud Storage (GCS)** | ADLS Gen2 | Same physical-home role for Delta tables; paths become `gs://...` instead of `abfss://...`. |
| Table format | **Delta Lake** | Delta Lake | Unchanged — Delta is the same engine on every cloud. |
| Compute | **Databricks on Google Cloud** | Azure Databricks | Same Spark/Photon runtime, same Auto Loader, same Structured Streaming APIs. |
| Identity for storage access | **GCP Service Account**, registered as a Unity Catalog Storage Credential | Managed Identity / service principal | Same "the cluster gets a role, not a user's static keys" shape — GCP's IAM service-account model instead of Azure AD app registrations. |
| Governance | **Unity Catalog** | Unity Catalog | Unchanged — same metastore concepts, GCP-hosted this time. |
| Orchestration | **Cloud Composer** (managed Apache Airflow) | Azure Data Factory | A return to Airflow's DAG/operator paradigm (project 1's tool), but as a managed GCP service instead of self-hosted — a third orchestration story alongside self-hosted Airflow and ADF's activity-graph model. |
| Query / DDL | Spark SQL | Spark SQL | Unchanged. |

**Deliberately excluded (same reasoning as projects 1-2):** no BigQuery as a
separate serving warehouse (gold Delta tables served via a Databricks SQL
warehouse fills that role — Unity Catalog also supports BigQuery
federation/external tables, but that's a different exercise), no dbt, no
ML/MLflow, no Delta Live Tables.

---

## 7. Data Model (planned)

### Source A — shipment tracking events (JSON, streaming)
| Field | Type | Notes |
|---|---|---|
| event_id | string | Unique per event |
| event_type | string | `label_created`, `picked_up`, `in_transit`, `out_for_delivery`, `delivered`, `exception` |
| shipment_id | string | Groups events into one shipment's journey |
| order_id | string | Links back to the fulfilling order |
| vehicle_id | string | Nullable (only present on transit-related scans, not `label_created`) |
| event_ts | timestamp (string) | Scan/sensor event time |
| temperature_c | double | Cold-chain sensor reading — **hinted field**: a malformed reading (`"ERR"`, a sensor fault code) forces a genuine cast failure into `_rescued_data`, same rescue mechanism as `cart_value`/`premium_estimate` in projects 1-2 |
| properties | object | **Free-form; a new carrier integration adds fields without warning** — the reason for `_rescued_data` |

### Source B — order fulfillment change feed (batch, CDC)
| Field | Type | Notes |
|---|---|---|
| order_id | string | Business key, merge key |
| op | string | `I` insert, `U` update, `D` delete/cancelled |
| _change_ts | timestamp | When the change happened (ordering key for dedup) |
| warehouse_id | string | |
| customer_id | string | |
| status | string | `CREATED` / `PICKED` / `PACKED` / `SHIPPED` / `DELIVERED` / `RETURNED` / `CANCELLED` |
| item_count | int | |
| order_value | decimal(18,2) | |
| order_placed_ts | timestamp | |

### Reference dims
`warehouses(warehouse_id, name, region, ...)`,
`carriers(carrier_code, name, service_level, ...)`.
Customer PII (name, email, shipping address) lives on a `dim_customers`
table and is tagged in Unity Catalog exactly as `dim_policyholders`
was in project 2 — excluded from gold.

### Target (silver → gold)
`silver.orders` — current-state mirror (one row per live `order_id`).
`gold.daily_delivery_summary` — on-time delivery rate + volume per day per
carrier (streaming-fed — delivery timing is a scan-event signal, same
"streaming feeds the headline metric" asymmetry as project 2's bind
summary).
`gold.order_fulfillment_summary` — order volume / avg fulfillment cycle
time / status breakdown by warehouse (batch/CDC-fed).
`gold.shipment_funnel` — label-created → picked-up → shipped → delivered
conversion, daily.

---

## 8. Design Decisions (carried over, unless noted)

Every design decision from projects 1-2 applies unchanged: rescued column
over a fixed schema, CDC via `MERGE` not truncate-and-reload, dedup-to-
latest before merging, bronze append-only / silver current-state, streaming
supervised separately from scheduled batch, retries for infra not for data,
PII isolated early, DQ checks scoped to the latest ingest batch from day
one. See
[`ecommerce-lakehouse-databricks/README.md` §7](../ecommerce-lakehouse-databricks/README.md#7-design-decisions-the-why-in-one-place)
for the full reasoning — repeating it here would just be a copy.

**New decisions specific to this project:**
- **Cloud Composer / Airflow calls Databricks via the Databricks provider's
  `DatabricksSubmitRunOperator`** (same operator family project 1 used),
  with the connection's host + token stored in **Secret Manager** (Cloud
  Composer's supported secrets backend) rather than as a plaintext Airflow
  Connection — the GCP-native equivalent of "don't put secrets in the DAG."
- **This project targets Track B (real GCP) as the primary live-tested
  path**, not Free Edition — see §10 for exactly what that requires before
  any of this can be run for real.

---

## 9. Repository Structure
```
logistics-lakehouse-gcp/
├── README.md                     # this file
├── PLAYBOOK.md                   # setup: real GCP (primary) + Free Edition (optional, $0)
├── databricks.yml                # Databricks Asset Bundle — defines/deploys the job
├── conf/pipeline_config.yaml     # catalog/paths/table names, free_edition|gcp profiles
├── data/sample/                  # shipment JSON, order CDC CSVs, dim CSVs
├── notebooks/run_task.py         # generic notebook_task runner (see docs/runbook.md INC-1)
├── day1_batch_job.json           # real multi-task Jobs API payload used for manual validation
├── src/
│   ├── common/                   # config loader + Spark/session helpers
│   ├── bronze/                   # stream_shipments_autoloader.py, batch_orders_ingest.py, batch_reference_ingest.py
│   ├── silver/                   # silver_shipment_funnel.py, silver_orders_cdc.py, dim_*.py
│   ├── gold/                     # gold_daily_delivery_summary.py, gold_order_fulfillment_summary.py, gold_shipment_funnel.py
│   └── dq/                       # validation_rules.py
├── sql/ddl/, sql/maintenance/    # catalog/table DDL, OPTIMIZE/VACUUM
├── airflow/dags/                 # Cloud Composer DAGs (batch + maintenance)
├── scripts/                      # setup + local-run helpers
└── docs/
    ├── README.md                 # phase-by-phase build plan
    └── runbook.md                # real incident log (INC-1 through INC-3)
```

---

## 10. What Was Actually Run (real GCP + Databricks-on-GCP)

Track B here means actual infrastructure that was actually exercised, not
a documented-only guide. What was actually stood up:

1. **A real GCP project (`logistics-lakehouse`)** with billing enabled and
   a budget alert set.
2. **A real Databricks-on-Google-Cloud workspace**, provisioned via the
   GCP Marketplace (the direct account-console signup route failed with a
   login error) — a separate signup from Databricks Free Edition, with its
   own Unity Catalog metastore.
3. **Two real GCS buckets** (raw landing + managed/checkpoint), with a
   Unity-Catalog-managed Storage Credential and two External Locations —
   see `PLAYBOOK.md` §B4 for the real IAM permission chain that was
   actually required (project-level `storage.admin`, not just bucket-level
   `storage.objectAdmin`).
4. **A real Cloud Composer environment**, stood up last, used to trigger
   `logistics_batch_pipeline` for real, and **torn down immediately after
   confirming a successful end-to-end run** (verified with real row counts
   across bronze/silver/gold, not just a green DAG state) — per the
   continuous-billing warning below. It no longer exists; recreating it
   follows `PLAYBOOK.md` §B8.

**Three real incidents were hit and fixed along the way** (full writeups in
[`docs/runbook.md`](./docs/runbook.md)):
- **INC-1** — this workspace tier's serverless network policy blocked
  Structured Streaming's checkpoint writes to external GCS (a raw Hadoop
  connector authentication path, not a Unity-Catalog-credentialed one).
  Fixed by moving checkpoints/schema-tracking onto a Unity Catalog Volume.
- **INC-2** — the DQ gate correctly blocked a seeded bad cold-chain sensor
  reading (`"ERR"` where a number was expected), confirming the
  rescued-data-rate check and its latest-batch-only scoping both work
  against a real seeded failure.
- **INC-3** — Airflow's `DatabricksSubmitRunOperator` built single-task
  payloads that serverless compute rejects outright; fixed by wrapping
  every task in the Jobs API's multi-task (`tasks: [...]`) shape.

Worth flagging clearly, for anyone reproducing this: **a Cloud Composer
environment bills continuously from the moment it's created**, even
completely idle — roughly the cost of a small always-on environment,
several hundred dollars a month for even the smallest tier. It was stood
up only once everything else was validated via direct CLI job submissions,
and torn down right after confirming the DAG orchestrates everything end
to end — see `PLAYBOOK.md` §B8-B10 for the exact sequence.
