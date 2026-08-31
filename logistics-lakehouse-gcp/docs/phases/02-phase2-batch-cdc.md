# Phase 2 — Batch Ingest + Change Data Capture (MERGE)

**Goal:** turn a daily order-fulfillment **change feed** (I/U/D) into a
correct **current-state** silver table. This is Pipeline B, and the CDC
core of the project.

Code: `src/bronze/batch_orders_ingest.py`, `src/bronze/batch_reference_ingest.py`,
`src/silver/silver_orders_cdc.py`

## 2.1 Bronze = append-only raw changes
`batch_orders_ingest.py` appends the change file exactly as it arrived
(`op`, `_change_ts` preserved). Prefers `COPY INTO` (idempotent, tracks
loaded files); falls back to `spark.read` locally.

**Applied preemptively, not discovered the hard way:** the `COPY INTO`
SELECT uses an explicit `(name, type)` list, each column individually
`CAST` — not a naive comma-split of the DDL string (which breaks on
`DECIMAL(18,2)`'s internal comma) and not an implicit type coercion (Delta's
schema-merge check refuses `STRING` against a typed target column
otherwise). This exact class of bug was `ecommerce-lakehouse-databricks`'s
INC-5/INC-6 — fixed correctly here from day one instead of rediscovered.

## 2.2 Reference dims as a real dependency
`batch_reference_ingest.py` loads `warehouses.csv` / `carriers.csv` /
`customers.csv` into bronze, and is wired as a genuine task dependency for
the three dim-building tasks (not a manual, undocumented step) — applying
the lesson from `ecommerce-lakehouse-databricks`'s INC-8 (a skipped
reference load there produced `TABLE_OR_VIEW_NOT_FOUND` downstream) from
the start rather than hitting it live.

## 2.3 Dedup to latest change per key
```python
w = Window.partitionBy("order_id").orderBy(F.col("_change_ts").desc(), F.col("_ingest_ts").desc())
latest = changes.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
```
An order can move `PICKED` → `PACKED` the same day; only the latest change
per `order_id` should win.

## 2.4–2.5 The MERGE (insert / update / delete)
```python
tgt.alias("t").merge(latest.alias("s"), "t.order_id = s.order_id")
   .whenMatchedDelete(condition="s.op = 'D'")
   .whenMatchedUpdate(set={...})
   .whenNotMatchedInsert(condition="s.op <> 'D'", values={...})
   .execute()
```
A delete for an order never seen before is correctly a no-op.

## 2.6 Incremental + idempotent
Reads only bronze rows newer than silver's high-watermark
(`max(_updated_ts)`). Because the MERGE is keyed on `order_id`, **re-running
the same batch changes nothing** — this is what makes Cloud Composer retries
safe.

**Done when, confirmed live on real GCP:** after the day-1/day-2 batch job
runs, `bronze.order_changes` held 8 raw change rows and CDC-deduping/
merging collapsed them to `silver.orders = 3` current orders — confirmed via
a real Composer-triggered run, not just a local count (`docs/runbook.md`
INC-3 covers the orchestration payload fix that made this run for real
through Composer).
