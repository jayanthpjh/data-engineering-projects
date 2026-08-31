# Phase 8 — Incident, RCA & Wrap-up

**Goal:** exercise the whole system against real GCP infrastructure, and
package the story. Unlike projects 1-2 (where the seeded incident was the
main dramatic beat), this project's real incidents came from the
infrastructure itself, not just from seeded bad data — three of them,
fully documented in `docs/runbook.md`.

## 8.1 INC-1 — Serverless network policy blocked streaming checkpoints
The bronze shipment stream failed on every attempt with a
`CANNOT_LOAD_CHECKPOINT_FILE_MANAGER` error tracing back to a blocked call
to the GCE instance metadata server. Root cause: Structured Streaming's
checkpoint manager uses a raw Hadoop GCS connector (not the
Unity-Catalog-credentialed path plain reads use), and this workspace tier's
serverless network policy blocks that connector's metadata-server
authentication — a policy that couldn't be edited from this account tier
either (`PERMISSION_DENIED: ... pricing tier(s) ENTERPRISE, DEDICATED,
OEM_CORE`). Fixed by moving checkpoints/schema-tracking onto a Unity
Catalog Volume instead of the external bucket. The diagnosis included
disproving an initial hypothesis (that the block was `spark_python_task`-
specific) by testing the same failure under `notebook_task` too — a real
example of a plausible-looking first theory turning out wrong.

## 8.2 INC-2 — DQ gate correctly blocked seeded bad data
Day 2's sample data was seeded with one malformed cold-chain reading
(`evt_3009`, `"temperature_c":"ERR"`). The `shipment_rescued_rate` check
(20% on that batch, against a 5% threshold) correctly failed the pipeline —
confirming the rescue mechanism, the DQ check, and its latest-batch-only
scoping all work against a real seeded failure, not just in local
reasoning. Day 3's clean data then passed cleanly, confirming the gate
self-heals once bad data stops arriving.

## 8.3 INC-3 — Orchestration payload shape rejected by serverless
The first real Cloud Composer-triggered run failed on every task with a 400
error requiring a cluster spec that doesn't exist for serverless compute.
Root cause: `DatabricksSubmitRunOperator`'s default single-task payload
shape versus the multi-task shape serverless actually requires — and the
reason manual CLI testing never caught this (it had used the multi-task
shape from the start). Fixed, re-run, and verified with real row counts
across every table in the DAG's path.

## Design note validated live: streaming watermark lag
`silver_shipment_funnel.py`'s `withWatermark("event_ts", "2 hours")` +
`window("event_ts", "30 minutes")` means a single batch's data can't emit a
window's output until a *later* batch proves the watermark has passed that
window's end. Confirmed live across real runs: **0 funnel rows after day 1
alone**, **8 rows after day 3**, **9 rows after day 4** — the same behavior
already proven three times over in `insurance-claims-lakehouse-azure`'s
quote funnel, now confirmed a fourth time on a fourth stack (GCP/Cloud
Composer). Not a bug; Spark correctly withholding output until the
watermark can prove a window is closed.

## 8.4 What this proves, beyond the pattern itself
Every other project in this portfolio proved the two-pipeline lakehouse
pattern (rescued column + schema evolution / CDC via MERGE) on Databricks
Free Edition, with Track B left as a documented-but-unexecuted deployment
guide. This project inverted that: Track B — real GCP, a real
Databricks-on-Google-Cloud workspace, a real Cloud Composer environment —
was the actually-executed path, and every incident above is a real
infrastructure/orchestration failure encountered doing so, not a seeded
data scenario alone.

## 8.5 Interview narrative
1. **Frame the contrast with projects 1-2:** same core pattern, but this
   time the real-cloud track is what actually ran, cost money, and
   surfaced real infra incidents — not just data-quality incidents.
2. **Walk the medallion**, same as always — bronze→silver→gold, streaming
   supervised separately from batch.
3. **Tell the CDC story:** append-only bronze, dedup-to-latest, idempotent
   MERGE with delete handling — proven with real row counts (8 raw changes
   → 3 current orders).
4. **Land the incidents in order:** a network-policy block that required
   disproving a first hypothesis (INC-1), a DQ gate correctly catching
   seeded bad data (INC-2), and an orchestration payload-shape bug that
   only surfaced once Composer itself ran a task for real (INC-3) — three
   different classes of failure (platform config, data quality,
   API-contract mismatch), all diagnosed from real error text and fixed on
   real infrastructure.
5. **Close with cost discipline:** Cloud Composer bills continuously from
   creation; it was stood up last, validated, and torn down immediately —
   the same operational judgment a real platform team would need to
   exercise, not just the pipeline mechanics.
