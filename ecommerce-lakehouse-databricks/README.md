# E-Commerce Lakehouse on Databricks + AWS

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)](https://www.databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4)](https://delta.io/)
[![Structured Streaming](https://img.shields.io/badge/Structured%20Streaming-Auto%20Loader-informational)](https://docs.databricks.com/en/structured-streaming/index.html)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![AWS S3](https://img.shields.io/badge/AWS-S3-FF9900?logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)
[![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-governance-6E56CF)](https://www.databricks.com/product/unity-catalog)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

A production-shaped **Databricks lakehouse** for an e-commerce business,
built to demonstrate the platform skills a modern data engineering role
asks for: **Delta Lake medallion architecture, Unity Catalog governance,
Structured Streaming with Auto Loader, Change Data Capture, and Airflow
orchestration** — on **AWS S3** storage.

> **Built *and* live-tested, not just designed.** Every pipeline here has
> been deployed and run end-to-end on a real Databricks workspace (Free
> Edition, $0) via the included Databricks Asset Bundle — not just reasoned
> about locally. That live run surfaced four real bugs, which were
> root-caused, fixed, and re-verified against a running job: a `COPY INTO`
> that was silently failing and masking a non-idempotent fallback, and a
> Structured Streaming watermark-lag characteristic that made sessions
> "go missing." Plus, the data-quality gate was watched **correctly fail**
> on seeded schema drift and **correctly recover** after the fix — a real
> detect → root-cause → fix → verify loop. Full writeup, with the exact
> numbers from those runs: [`docs/runbook.md`](./docs/runbook.md) (INC-5
> through INC-8).

**New here? Pick your path:**
| I am a... | Start here |
|---|---|
| Recruiter / hiring manager skimming this | This README, then [`docs/runbook.md`](./docs/runbook.md) for evidence this was actually run, not just written |
| Developer evaluating the code | [§8 Repository Structure](#8-repository-structure) → `src/`, then [`PLAYBOOK.md`](./PLAYBOOK.md) to run it yourself |
| Learner following along as a tutorial | [`docs/README.md`](./docs/README.md) — the phase-by-phase build path, smallest-runnable-increment first |

It deliberately runs **two different pipelines with two different
processing models**, because real platforms rarely have just one:

- **Pipeline A — Streaming:** clickstream events land continuously in S3 and
  are ingested with **Auto Loader**, using a **rescued data column** so
  malformed / unexpected fields are never silently dropped.
- **Pipeline B — Batch + CDC:** the orders system emits a daily change feed
  (inserts / updates / deletes); it is ingested as a **batch** and applied to
  the lakehouse with **Change Data Capture (MERGE)** so the silver table is a
  correct, deduplicated current-state mirror of the source.

---

## 1. Purpose & Business Context

An online store produces two very different kinds of data:

1. **Clickstream** — a firehose of page views, product views, add-to-carts,
   and searches. High volume, semi-structured JSON, schema that drifts as the
   web team ships new events. You want it in the lakehouse **within minutes**,
   and you can **never afford to lose a field** just because it was
   unexpected.
2. **Orders** — the transactional source of truth. Lower volume, structured,
   but **mutable**: an order gets created, then updated (status changes,
   address edits), sometimes cancelled/deleted. The warehouse must reflect the
   *current* state, correctly, without double-counting.

These two shapes force two different engineering answers — streaming ingest
with schema rescue for the first, batch CDC for the second — and that
contrast is the whole point of the project.

**Output:** clean, governed, query-ready **gold** tables (daily sales,
product performance, session funnels) that BI and analysts can trust.

---

## 2. Architecture Overview

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        S1["Clickstream events<br/>JSON, continuous"]
        S2["Orders change feed<br/>CSV/JSON, daily batch"]
        S3ref["products.csv / users.csv<br/>reference dims"]
    end

    subgraph S3["Amazon S3 (raw landing)"]
        R1["s3://.../raw/clickstream/"]
        R2["s3://.../raw/orders/"]
        R3["s3://.../raw/reference/"]
    end

    subgraph BRZ["Bronze (Delta, raw+rescued)"]
        B1["bronze.clickstream_events<br/>+ _rescued_data"]
        B2["bronze.orders_changes<br/>raw CDC feed"]
        B3["bronze.products / bronze.users"]
    end

    subgraph SLV["Silver (clean, conformed, current-state)"]
        V1["silver.clickstream_sessions"]
        V2["silver.orders<br/>CDC MERGE -> current state"]
        V3["silver.dim_products / dim_users (SCD)"]
    end

    subgraph GLD["Gold (serving)"]
        G1["gold.daily_sales"]
        G2["gold.product_performance"]
        G3["gold.session_funnel"]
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

    AF["Apache Airflow"] -.orchestrates batch + maintenance.-> B2
    AF -.triggers.-> V2
    AF -.OPTIMIZE / VACUUM.-> GLD
```

**How to read it:** data flows one way through **bronze → silver → gold**
(the medallion pattern). Bronze is the immutable landing of exactly what
arrived (plus `_rescued_data`). Silver is where cleaning, conforming, and
**CDC** happen. Gold is business-level aggregates. Airflow drives the *batch*
side and the housekeeping; the *streaming* side runs continuously and is
supervised, not scheduled.

---

## 3. The Two Pipelines, Side by Side

| | **Pipeline A — Clickstream** | **Pipeline B — Orders** |
|---|---|---|
| Processing model | **Streaming** (Structured Streaming) | **Batch** (daily) |
| Ingest tool | **Auto Loader** (`cloudFiles`) | `spark.read` / `COPY INTO` |
| Source shape | Semi-structured JSON, drifting schema | Structured change feed w/ op codes |
| Signature technique | **Rescued data column** + schema evolution | **CDC via `MERGE INTO`** |
| Trigger | `availableNow` (demo) / continuous (prod) | Airflow `@daily` |
| Failure stance | Never drop a field; quarantine to `_rescued_data` | Never corrupt current state; stage-then-merge |
| Output | `silver.clickstream_sessions` | `silver.orders` (current-state mirror) |

---

## 4. Data Flow — Orders CDC, step by step

```mermaid
sequenceDiagram
    participant Src as Orders source
    participant S3 as S3 raw/orders
    participant Brz as bronze.orders_changes
    participant Slv as silver.orders
    participant Airflow

    Airflow->>S3: (upstream) daily change file lands
    Airflow->>Brz: run batch_orders_ingest (append raw changes)
    Brz->>Brz: keep every change row (op = I/U/D, _change_ts)
    Airflow->>Slv: run silver_orders_cdc
    Slv->>Brz: read only NEW changes (by batch/watermark)
    Slv->>Slv: dedup to latest change per order_id (row_number)
    Slv->>Slv: MERGE: match on order_id<br/>WHEN MATCHED AND op='D' THEN DELETE<br/>WHEN MATCHED THEN UPDATE<br/>WHEN NOT MATCHED AND op<>'D' THEN INSERT
    Slv-->>Airflow: current-state table, idempotent & rerunnable
```

---

## 5. Tech Stack: What and Why

| Layer | Technology | Why this, specifically |
|---|---|---|
| Storage | **Amazon S3** | Cheap, durable object store; the physical home of every Delta table. Raw landing zone stays immutable. |
| Table format | **Delta Lake** | ACID transactions, `MERGE` (the whole CDC story), time travel, schema evolution, `OPTIMIZE`/`VACUUM`. None of the CDC or streaming guarantees work cleanly on plain Parquet. |
| Compute | **Databricks (Spark)** | Managed Spark with Auto Loader, Structured Streaming, and Photon; no cluster ops. The job explicitly targets Databricks. |
| Streaming ingest | **Auto Loader (`cloudFiles`)** | Incremental file discovery + **rescued data column** + schema evolution out of the box — exactly the "never lose a field" requirement for drifting clickstream JSON. |
| Change handling | **Delta `MERGE INTO`** | The idiomatic CDC primitive: apply insert/update/delete against current state atomically and idempotently. |
| Governance | **Unity Catalog** | Three-level namespace (`catalog.schema.table`), lineage, and access control across bronze/silver/gold. |
| Orchestration | **Apache Airflow** | Schedules the batch pipeline + maintenance, models dependencies as a DAG, retries infra failures. Uses the Databricks provider (`DatabricksSubmitRunOperator` / `DatabricksRunNowOperator`). |
| Query / DDL | **Spark SQL** | Catalog/schema/table DDL, gold aggregations, and maintenance (`OPTIMIZE`, `VACUUM`, `ANALYZE`). |

**Deliberately excluded (and why):**
- **No Redshift / Snowflake** — the lakehouse *is* the warehouse here; gold Delta tables served through a SQL warehouse remove the need for a separate MPP system at this scale.
- **No dbt** — transformations are PySpark + Spark SQL owned by the pipeline, orchestrated by Airflow; adding dbt would duplicate the transformation layer without earning its keep at this scope.
- **No ML/MLflow** — this is a data *platform* project; keeping ML out keeps the story about ingestion, CDC, governance, and ops.
- **No Delta Live Tables** — DLT is a great declarative option, but using **plain Structured Streaming + jobs orchestrated by Airflow** keeps the orchestration explicit and portable, and shows the mechanics (checkpoints, MERGE) rather than hiding them. DLT is discussed as an alternative in `02-phase2-batch-cdc.md`.

---

## 6. Data Model

### Source A — clickstream events (JSON, streaming)
| Field | Type | Notes |
|---|---|---|
| event_id | string | Unique per event |
| event_type | string | `page_view`, `product_view`, `add_to_cart`, `search`, `checkout` |
| user_id | string | Nullable (anonymous sessions) |
| session_id | string | Groups events into a visit |
| product_id | string | Present for product/cart events |
| event_ts | timestamp (string) | Client event time |
| properties | object | **Free-form; the web team adds keys without warning** — the reason we need `_rescued_data` |

### Source B — orders change feed (batch, CDC)
| Field | Type | Notes |
|---|---|---|
| order_id | string | Business key, merge key |
| op | string | `I` insert, `U` update, `D` delete |
| _change_ts | timestamp | When the change happened (ordering key for dedup) |
| user_id | string | |
| product_id | string | |
| quantity | int | |
| amount | decimal(18,2) | |
| status | string | `PLACED` / `SHIPPED` / `CANCELLED` ... |
| order_ts | timestamp | |

### Reference dims
`products(product_id, name, category, unit_price, ...)`,
`users(user_id, email*, country, signup_ts, ...)` — *email is PII, tagged in
Unity Catalog and excluded from gold.*

### Target (silver → gold)
`silver.orders` — current-state mirror (one row per live `order_id`).
`gold.daily_sales` — revenue/units per day per category.
`gold.product_performance` — views → cart → purchase funnel per product.
`gold.session_funnel` — session-level conversion metrics from clickstream.

---

## 7. Design Decisions (the "why", in one place)

- **Rescued data column, not a fixed schema** — clickstream `properties` drift
  constantly; `rescuedDataColumn` captures anything that doesn't fit the
  declared schema into `_rescued_data` so it's queryable later instead of
  silently lost. Data loss is the one unrecoverable failure in ingestion.
- **CDC via `MERGE`, not truncate-and-reload** — orders are mutable and large;
  reloading everything nightly is wasteful and loses history. `MERGE` applies
  only the day's changes and is **idempotent**, so a rerun after a failure is
  safe by construction.
- **Dedup to latest change per key before merging** — a change feed can carry
  several changes for one `order_id` in one batch; `row_number()` over
  `_change_ts` picks the winning row so the `MERGE` is deterministic.
- **Stage in bronze, transform in silver** — bronze keeps *every* raw change
  (full audit trail + replay); silver holds current state. A bad silver run
  can always be rebuilt from bronze.
- **Streaming is supervised, batch is scheduled** — the clickstream stream runs
  with checkpoints and `availableNow`/continuous triggers; only the batch +
  maintenance work goes in Airflow. Putting a long-running stream "in" a daily
  DAG is a common anti-pattern this avoids.
- **Retries for infra, not for data** — Airflow retries transient
  cluster/S3 errors; a data-quality failure fails loudly and is not retried,
  because a rerun won't fix a bad upstream file.
- **PII isolated early** — user email is tagged in Unity Catalog and dropped
  before gold, so downstream consumers physically cannot join it in.

---

## 8. Repository Structure
```
ecommerce-lakehouse-databricks/
├── README.md                     # this file — start here
├── LICENSE                       # MIT
├── PLAYBOOK.md                   # setup: Track A (Free Edition, $0) + Track B (real AWS)
├── databricks.yml                # Databricks Asset Bundle: the 11-task job, wired end to end
├── .env.sample
├── requirements.txt
├── conf/pipeline_config.yaml     # catalog/paths/table names in one place, free_edition|aws profiles
├── data/sample/                  # clickstream JSON, orders CDC CSVs, dim CSVs
│   ├── clickstream/              # 4 days of sample events, incl. the seeded schema-drift + recovery files
│   └── orders/                   # 2-day change feed (insert/update/delete)
├── src/
│   ├── common/                   # config loader + Spark/session helpers
│   ├── bronze/                   # stream_clickstream_autoloader.py (streaming), batch_orders_ingest.py + batch_reference_ingest.py (batch)
│   ├── silver/                   # silver_clickstream.py, silver_orders_cdc.py (the CDC MERGE), dim_*.py
│   ├── gold/                     # gold_daily_sales.py, gold_product_performance.py, gold_session_funnel.py
│   └── dq/                       # validation_rules.py — the observe-then-enforce DQ gate
├── sql/ddl/                      # catalog/schema/table DDL
├── sql/maintenance/              # OPTIMIZE / VACUUM / ANALYZE
├── airflow/dags/                 # ecommerce_batch_pipeline_dag.py, ecommerce_maintenance_dag.py (Track B)
├── infra/                        # IAM trust policy + S3 access policy (Track B)
├── scripts/                      # setup + local-run helpers
└── docs/
    ├── README.md                 # tutorial index — the phase-by-phase build path (learner's route)
    ├── phases/                   # 01–08, one markdown file per phase, smallest-runnable-increment first
    └── runbook.md                # incident log — INC-5 onward are real bugs hit + fixed live
```

---

## 9. Getting Started (two tracks)

**Track A — run it free, right now (Databricks Free Edition):** no AWS, no
bill. Clone the repo, configure the Databricks CLI, and deploy the whole
pipeline as a Databricks Asset Bundle (`databricks bundle deploy && databricks
bundle run`) — the same steps this project was actually validated with. Full
steps in [`PLAYBOOK.md`](./PLAYBOOK.md) §A.

**Track B — run it on your own AWS:** provision S3 buckets + an IAM instance
profile, point `conf/pipeline_config.yaml` at your S3 zones, and let Airflow
drive the Databricks jobs. Full steps in [`PLAYBOOK.md`](./PLAYBOOK.md) §B.

If something breaks, check [`docs/runbook.md`](./docs/runbook.md) first.

## 10. Build Documentation (the tutorial path)
Built incrementally — smallest working increment first, one capability at a
time — so it also works as a step-by-step reference for learning this stack.
Start at [`docs/README.md`](./docs/README.md) for the phase/sub-phase map,
then read [`docs/phases/01-phase1-streaming-ingestion.md`](./docs/phases/01-phase1-streaming-ingestion.md)
through [`08-phase8-incident-and-wrapup.md`](./docs/phases/08-phase8-incident-and-wrapup.md) in order.

## 11. How to Present This in an Interview
Lead with the **two-pipeline contrast**: "clickstream needed streaming ingest
that never drops a field, so Auto Loader + rescued column; orders needed
correct mutable state, so batch CDC with MERGE." Then walk the build order
(bronze → silver → gold → orchestration → a real incident from
`docs/runbook.md` INC-5–INC-8). That maps directly to ingestion,
transformation, CDC, governance, orchestration, and production support — and
because those incidents were genuinely hit and fixed live, not staged, they
hold up under follow-up questions.

## License
[MIT](./LICENSE) — use this as a reference, fork it, or build your own
version. Attribution appreciated but not required.
