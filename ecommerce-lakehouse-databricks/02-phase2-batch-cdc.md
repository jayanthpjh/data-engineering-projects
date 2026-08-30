# Phase 2 — Batch Ingest + Change Data Capture (MERGE)

**Goal:** turn a daily orders **change feed** (I/U/D) into a correct
**current-state** silver table. This is Pipeline B, and the CDC core of the
whole project.

Code: `src/bronze/batch_orders_ingest.py`, `src/silver/silver_orders_cdc.py`

## 2.1 Bronze = append-only raw changes
`batch_orders_ingest.py` appends the change file exactly as it arrived (keeping
`op` and `_change_ts`). Prefer `COPY INTO` (idempotent, remembers loaded
files); fall back to `spark.read` locally. Bronze never dedups — it's the
audit trail and the replay source.

## 2.2 Create empty `silver.orders`
Current-state contract: one row per live `order_id`. DDL in
`sql/ddl/02_create_tables.sql` (code also creates it lazily).

## 2.3 Dedup to latest change per key
A single batch can carry several changes for one order (the sample has two
changes for `o_5001`). Pick the winner:
```python
w = Window.partitionBy("order_id").orderBy(F.col("_change_ts").desc())
latest = changes.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
```
Deterministic input is what makes the MERGE correct.

## 2.4–2.5 The MERGE (insert / update / delete)
```python
tgt.alias("t").merge(latest.alias("s"), "t.order_id = s.order_id")
   .whenMatchedDelete(condition="s.op = 'D'")
   .whenMatchedUpdate(set={...})
   .whenNotMatchedInsert(condition="s.op <> 'D'", values={...})
   .execute()
```
- update `o_5001` → DELIVERED, `o_5002` qty 2→3
- delete `o_5003` (source cancelled+removed)
- insert `o_5004`
- a delete for an order we've never seen is a correct no-op.

## 2.6 Incremental + idempotent
Read only bronze rows newer than silver's high-watermark (`max(_updated_ts)`).
Because MERGE is keyed on `order_id`, **re-running the same batch changes
nothing** — the Airflow retry story depends on this.

## Why not DLT `APPLY CHANGES INTO`?
DLT offers declarative CDC (`APPLY CHANGES ... SEQUENCE BY`) and is excellent.
We use an explicit `MERGE` here so the mechanics (dedup, watermark,
idempotency) are visible and the job is orchestrated by Airflow rather than a
DLT pipeline. Swapping to DLT later is a drop-in for `silver_orders_cdc.py`.

**Done when:** after day-2 changes, `silver.orders` has o_5001(DELIVERED),
o_5002(qty 3), o_5004(PLACED), and NO o_5003 — and a rerun is a no-op.
