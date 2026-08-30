# Insurance Claims & Quoting Lakehouse on Databricks + Azure

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4)](https://delta.io/)
[![Structured Streaming](https://img.shields.io/badge/Structured%20Streaming-Auto%20Loader-informational)](https://docs.databricks.com/en/structured-streaming/index.html)
[![Azure Data Factory](https://img.shields.io/badge/Azure%20Data%20Factory-0078D4?logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/en-us/products/data-factory)
[![ADLS Gen2](https://img.shields.io/badge/ADLS%20Gen2-0078D4?logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/en-us/products/storage/data-lake-storage)
[![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-governance-6E56CF)](https://www.databricks.com/product/unity-catalog)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](../ecommerce-lakehouse-databricks/LICENSE)

> **Status: built and live-tested (Track A).** Every pipeline, the Asset
> Bundle deploy, the CDC merge logic, and the data quality gate have been run
> end to end on a real Databricks Free Edition workspace — not just reasoned
> about. See [`docs/runbook.md`](./docs/runbook.md) for the real incident hit
> on the first live run (INC-1) and two confirmed-expected-behavior design
> notes (streaming watermark lag, CDC delete-before-insert semantics). Track
> B (real Azure/ADLS/ADF) is documented in `PLAYBOOK.md` but not yet
> executed, same as project 1's Track B (AWS).

The companion piece to [`ecommerce-lakehouse-databricks`](../ecommerce-lakehouse-databricks):
same core discipline — **Delta Lake medallion architecture, Unity Catalog
governance, Structured Streaming with Auto Loader, Change Data Capture** —
deliberately rebuilt on a **different cloud (Azure)** and a **different
domain (P&C insurance)**, instead of re-skinning the e-commerce project.
That contrast is the point: it's evidence of "I know the pattern, not just
one cloud's flavor of it."

It keeps the same **two-pipeline, two-processing-model** shape:

- **Pipeline A — Streaming:** quote & application events from the online /
  agent quoting portal land continuously and are ingested with **Auto
  Loader**, using a **rescued data column** so new fields (new coverage
  types, new product riders) are never silently dropped.
- **Pipeline B — Batch + CDC:** the claims system emits a daily change feed
  as claims move through their lifecycle (opened, updated, closed); it's
  ingested as a **batch** and applied with **CDC (`MERGE`)** so the silver
  claims table is a correct, deduplicated current-state mirror.

---

## 1. Why this domain, why Azure

**Domain — P&C insurance quoting & claims:** chosen deliberately over a
second e-commerce project. Two reasons: it avoids the portfolio reading as
one project copy-pasted twice, and it's a closer match to real insurance
data-engineering work (relevant given the author's background), so the
entities and lifecycle logic below aren't just plausible-sounding — they're
modeled on how quoting and claims data actually behaves.

**Cloud — Azure, via Azure Databricks:** the storage layer, identity model,
and orchestration change; the lakehouse engine (Databricks: Delta Lake,
Structured Streaming, Auto Loader, Unity Catalog) does not. That's
deliberate — the interesting engineering (CDC, schema rescue, medallion
layering) is cloud-agnostic, and this project exists to demonstrate that
directly against the AWS version rather than assert it in prose.

**Orchestration — Azure Data Factory, not Airflow (a deliberate divergence
from project 1):** project 1 used Airflow because it's cloud-agnostic and
portable. This project intentionally swaps to **ADF** instead, to actually
demonstrate Azure-native orchestration rather than "the same Airflow DAGs
pointed at a different cloud" — a real second orchestration paradigm
(trigger-based pipelines + Linked Services calling Databricks, vs. Python
DAGs calling the Databricks API) is a stronger, more honest skill signal
than swapping only the storage layer.

---

## 2. The domain, concretely

An insurance carrier's quoting and claims data has the same "two shapes,
two answers" property that motivated project 1:

1. **Quote & application events** — a firehose of quote-started,
   coverage-selected, application-submitted events from web/agent portals.
   High volume, semi-structured JSON, and the schema drifts constantly as
   underwriting rolls out new products, riders, and state-specific coverage
   fields. You can't afford to silently drop a new field just because it
   wasn't in yesterday's schema — that's the same rescued-data-column case
   as clickstream, with a more consequential failure mode (a dropped field
   here can mean a mispriced or non-compliant quote, not just a broken
   dashboard).
2. **Claims** — the transactional source of truth for a claim's lifecycle:
   opened (FNOL — First Notice of Loss), under investigation, approved or
   denied, paid, closed. Mutable, lower volume, and the warehouse must
   reflect *current* status correctly — the same CDC problem as orders, with
   a similar op-coded change feed (insert on FNOL, update on every status
   change, rare deletes for withdrawn claims).

**Output:** governed, query-ready **gold** tables — bind/premium summary,
claims summary, and a quote-to-bind conversion funnel — that underwriting
and claims analytics can trust.

---

## 3. Architecture Overview

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        S1["Quote/application events<br/>JSON, continuous"]
        S2["Claims change feed<br/>CSV/JSON, daily batch"]
        S3ref["agents.csv / products.csv<br/>reference dims"]
    end

    subgraph ADLS["Azure Data Lake Storage Gen2 (raw landing)"]
        R1["abfss://.../raw/quotes/"]
        R2["abfss://.../raw/claims/"]
        R3["abfss://.../raw/reference/"]
    end

    subgraph BRZ["Bronze (Delta, raw+rescued)"]
        B1["bronze.quote_events<br/>+ _rescued_data"]
        B2["bronze.claims_changes<br/>raw CDC feed"]
        B3["bronze.agents / bronze.products"]
    end

    subgraph SLV["Silver (clean, conformed, current-state)"]
        V1["silver.quote_funnel_events"]
        V2["silver.claims<br/>CDC MERGE -> current state"]
        V3["silver.dim_agents / dim_products (SCD)"]
    end

    subgraph GLD["Gold (serving)"]
        G1["gold.daily_bind_summary"]
        G2["gold.claims_summary"]
        G3["gold.quote_to_bind_funnel"]
    end

    S1 --> R1 --> B1
    S2 --> R2 --> B2
    S3ref --> R3 --> B3
    B1 -->|Structured Streaming| V1
    B2 -->|MERGE / CDC| V2
    B3 --> V3
    V1 --> G3
    V2 --> G1
    V2 --> G2
    V3 --> G1
    V3 --> G2

    ADF["Azure Data Factory"] -.orchestrates batch + maintenance.-> B2
    ADF -.triggers.-> V2
    ADF -.OPTIMIZE / VACUUM.-> GLD
```

**How to read it:** identical shape to project 1's diagram — bronze → silver
→ gold, streaming supervised separately from batch. The only boxes that
changed are the storage layer (ADLS Gen2 instead of S3) and the orchestrator
(ADF instead of Airflow).

---

## 4. The Two Pipelines, Side by Side

| | **Pipeline A — Quoting** | **Pipeline B — Claims** |
|---|---|---|
| Processing model | **Streaming** (Structured Streaming) | **Batch** (daily) |
| Ingest tool | **Auto Loader** (`cloudFiles`) | `spark.read` / `COPY INTO` |
| Source shape | Semi-structured JSON, drifting schema (new products/riders) | Structured change feed w/ op codes (claim lifecycle) |
| Signature technique | **Rescued data column** + schema evolution | **CDC via `MERGE INTO`** |
| Trigger | `availableNow` (demo) / continuous (prod) | ADF scheduled trigger, `@daily` |
| Failure stance | Never drop a field; quarantine to `_rescued_data` | Never corrupt current claim status; stage-then-merge |
| Output | `silver.quote_funnel_events` | `silver.claims` (current-state mirror) |

---

## 5. Data Flow — Claims CDC, step by step

```mermaid
sequenceDiagram
    participant Src as Claims source system
    participant ADLS as ADLS Gen2 raw/claims
    participant Brz as bronze.claims_changes
    participant Slv as silver.claims
    participant ADF as Azure Data Factory

    ADF->>ADLS: (upstream) daily claims change file lands
    ADF->>Brz: run batch_claims_ingest (append raw changes)
    Brz->>Brz: keep every change row (op = I/U/D, _change_ts, status)
    ADF->>Slv: run silver_claims_cdc
    Slv->>Brz: read only NEW changes (by batch/watermark)
    Slv->>Slv: dedup to latest change per claim_id (row_number)
    Slv->>Slv: MERGE: match on claim_id<br/>WHEN MATCHED AND op='D' THEN DELETE<br/>WHEN MATCHED THEN UPDATE<br/>WHEN NOT MATCHED AND op<>'D' THEN INSERT
    Slv-->>ADF: current-state claims table, idempotent & rerunnable
```

---

## 6. Tech Stack: What, Why, and the AWS → Azure Mapping

| Layer | Azure service | AWS equivalent (project 1) | Why the swap is mostly mechanical |
|---|---|---|---|
| Storage | **ADLS Gen2** | Amazon S3 | Both are the physical home for Delta tables; ADLS Gen2's hierarchical namespace maps cleanly onto the same bronze/silver/gold path layout. Paths become `abfss://...` instead of `s3://...`. |
| Table format | **Delta Lake** | Delta Lake | Unchanged — Delta is the same engine on either cloud. |
| Compute | **Azure Databricks** | Databricks on AWS | Same Spark/Photon runtime, same Auto Loader, same Structured Streaming APIs. |
| Identity for storage access | **Managed Identity / service principal**, secrets in **Azure Key Vault**-backed secret scope | IAM instance profile | Both are "the cluster gets a role, not a user's static keys" — the mechanism differs (Azure AD app registration + RBAC on the storage account vs. an IAM role + instance profile), which is exactly the kind of Azure-specific knowledge this project exists to show. |
| Governance | **Unity Catalog** | Unity Catalog | Unchanged — Unity Catalog runs the same way on Azure Databricks. |
| Orchestration | **Azure Data Factory** (pipelines, triggers, Databricks Linked Service) | Apache Airflow | A genuine paradigm swap, not just a relocation — ADF pipelines/activities/triggers replace Airflow DAGs/operators/schedules. Documented as its own contrast, not glossed over. |
| Query / DDL | Spark SQL | Spark SQL | Unchanged. |

**Deliberately excluded (same reasoning as project 1):** no Synapse
Analytics / Fabric warehouse as a separate serving layer (gold Delta tables
served via a SQL warehouse fill that role), no dbt, no ML/MLflow, no Delta
Live Tables (plain Structured Streaming + ADF keeps the mechanics visible).

---

## 7. Data Model (planned)

### Source A — quote/application events (JSON, streaming)
| Field | Type | Notes |
|---|---|---|
| event_id | string | Unique per event |
| event_type | string | `quote_started`, `coverage_selected`, `application_submitted`, `bound` |
| quote_id | string | Groups events into one quoting session |
| agent_id | string | Nullable (direct-to-consumer quotes) |
| product_code | string | Which insurance product |
| event_ts | timestamp (string) | Client event time |
| properties | object | **Free-form; underwriting adds product/rider fields without warning** — the reason for `_rescued_data` |

### Source B — claims change feed (batch, CDC)
| Field | Type | Notes |
|---|---|---|
| claim_id | string | Business key, merge key |
| op | string | `I` insert, `U` update, `D` delete/withdrawn |
| _change_ts | timestamp | When the change happened (ordering key for dedup) |
| policy_id | string | |
| claim_type | string | e.g. `auto_collision`, `property_water`, `liability` |
| status | string | `FNOL` / `INVESTIGATING` / `APPROVED` / `DENIED` / `PAID` / `CLOSED` |
| reserve_amount | decimal(18,2) | Estimated liability |
| paid_amount | decimal(18,2) | Nullable until paid |
| claim_opened_ts | timestamp | |

### Reference dims
`agents(agent_id, name, agency, region, ...)`,
`products(product_code, name, category, ...)`.
Policyholder PII (email, DOB) lives on a `dim_policyholders` table and is
tagged in Unity Catalog exactly as `dim_users.email` was in project 1 —
excluded from gold.

### Target (silver → gold)
`silver.claims` — current-state mirror (one row per live `claim_id`).
`gold.daily_bind_summary` — premium written per day per product.
`gold.claims_summary` — claim volume / avg reserve / avg payout by type and status.
`gold.quote_to_bind_funnel` — quote-started → coverage-selected → submitted → bound conversion.

---

## 8. Design Decisions (carried over, unless noted)

Every design decision from project 1 applies unchanged: rescued column over
a fixed schema, CDC via `MERGE` not truncate-and-reload, dedup-to-latest
before merging, bronze append-only / silver current-state, streaming
supervised separately from ADF-scheduled batch, retries for infra not for
data, PII isolated early. See
[`ecommerce-lakehouse-databricks/README.md` §7](../ecommerce-lakehouse-databricks/README.md#7-design-decisions-the-why-in-one-place)
for the full reasoning — repeating it here would just be a copy, and the
whole point of this project is to prove the pattern travels, not restate it.

**New decision specific to this project:** ADF pipeline activities call
Databricks via a **Linked Service + Databricks notebook/Python activity**,
authenticated with a Databricks access-connector / Azure AD service
principal rather than a static PAT stored in ADF — this is the
Azure-native equivalent of the "retries for infra, not for data" and
"PII isolated early" governance posture from project 1, adapted to how ADF
actually authenticates against Databricks.

---

## 9. Repository Structure
```
insurance-claims-lakehouse-azure/
├── README.md                     # this file
├── PLAYBOOK.md                   # setup: Track A (Free Edition, $0, live-tested) + Track B (real Azure, documented)
├── databricks.yml                # Databricks Asset Bundle, 12-task job, live-deployed
├── conf/pipeline_config.yaml     # catalog/paths/table names, free_edition|azure profiles
├── .env.sample, requirements.txt # Track B local tooling config
├── scripts/setup_local.sh        # installs Databricks CLI, Azure CLI, python deps
├── data/sample/                  # quote/application JSON (incl. seeded schema-drift day 2), claims CDC CSVs, dim CSVs
├── src/
│   ├── common/                   # config loader + Spark/session helpers
│   ├── bronze/                   # stream_quotes_autoloader.py, batch_claims_ingest.py, batch_reference_ingest.py
│   ├── silver/                   # silver_quote_funnel.py, silver_claims_cdc.py, dim_*.py
│   ├── gold/                     # gold_daily_bind_summary.py, gold_claims_summary.py, gold_quote_to_bind_funnel.py
│   └── dq/                       # validation_rules.py — live-validated, see INC-1
├── sql/ddl/, sql/maintenance/    # catalog/table DDL, OPTIMIZE/VACUUM
├── adf/                          # ADF pipeline + linked service JSON (ARM-exportable)          [Track B, not yet written]
├── infra/                        # Azure identity/RBAC + storage account setup notes            [Track B, not yet written]
└── docs/
    ├── README.md                 # phase-by-phase build plan
    ├── phases/                   # 01-08 detailed phase docs, 1-5+8 live-tested, 6-7 documented (Track B)
    └── runbook.md                # real incident log — INC-1 + two live-validated design notes
```

---

## 10. Next Step
Track A (Free Edition) is built, live-tested end to end, and fully written
up — see [`docs/runbook.md`](./docs/runbook.md) for the real incident and
design notes, and [`docs/phases/`](./docs/phases/) for the phase-by-phase
build detail (phases 1-5 and 8 confirmed live; 6-7 documented as the Azure
Data Factory / Azure Monitor design). Remaining: Track B itself (`adf/`,
`infra/`, real ADLS Gen2) — documented in `PLAYBOOK.md` but, matching project
1's own AWS Track B, not yet actually executed against real Azure.
