# Phase 2 — Batch Ingest + Change Data Capture (MERGE)

**Goal:** turn a daily claims **change feed** (I/U/D) into a correct
**current-state** silver table. This is Pipeline B, and the CDC core of the
whole project — same algorithm as project 1's orders CDC, applied to a
claim's lifecycle instead of an order's.

Code: `src/bronze/batch_claims_ingest.py`, `src/silver/silver_claims_cdc.py`

## 2.1 Bronze = append-only raw changes
`batch_claims_ingest.py` appends the change file exactly as it arrived
(keeping `op` and `_change_ts`). Uses `COPY INTO` with an explicit
`(name, type)` column list and per-column `CAST`s baked in from day one —
project 1 hit this the hard way twice (INC-5: never derive a column list by
splitting a DDL string on commas, `DECIMAL(18,2)` breaks that; INC-6: COPY
INTO's own CSV reader infers everything as STRING, so an explicit CAST per
column is required against a typed target). Bronze never dedups — it's the
audit trail and the replay source.

## 2.2 Create empty `silver.claims`
Current-state contract: one row per live `claim_id`. DDL in
`sql/ddl/02_create_tables.sql` (code also creates it lazily).

## 2.3 Dedup to latest change per key
A single batch can carry several status changes for one claim in one day (a
claim can move `INVESTIGATING` → `APPROVED` same day — very common).
Pick the winner:
```python
w = Window.partitionBy("claim_id").orderBy(F.col("_change_ts").desc())
latest = changes.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
```
Deterministic input is what makes the MERGE correct.

## 2.4–2.5 The MERGE (insert / update / delete)
```python
tgt.alias("t").merge(latest.alias("s"), "t.claim_id = s.claim_id")
   .whenMatchedDelete(condition="s.op = 'D'")
   .whenMatchedUpdate(set={...})
   .whenNotMatchedInsert(condition="s.op <> 'D'", values={...})
   .execute()
```
- update `c_9001` → `APPROVED`, reserve `$4,200` (collapsed from two same-day
  updates)
- update `c_9002` → `DENIED`, `paid_amount=0.00`
- delete `c_9003` (withdrawn)
- insert `c_9004` (new FNOL)
- a delete for a claim we've never seen is a correct no-op — including the
  edge case where a claim's entire create-then-withdraw history lands in one
  batch (see `docs/runbook.md` Design Notes: the claim never appears in
  silver at all, by design, since bronze still has the full history).

## 2.6 Incremental + idempotent
Read only bronze rows newer than silver's high-watermark (`max(_updated_ts)`).
Because MERGE is keyed on `claim_id`, **re-running the same batch changes
nothing** — the ADF retry story depends on this.

## Why not DLT `APPLY CHANGES INTO`?
DLT offers declarative CDC (`APPLY CHANGES ... SEQUENCE BY`) and is
excellent. We use an explicit `MERGE` here so the mechanics (dedup,
watermark, idempotency) are visible and the job is orchestrated by ADF rather
than a DLT pipeline. Swapping to DLT later is a drop-in for
`silver_claims_cdc.py`.

## Validated live (Databricks Free Edition, Track A)
`silver.claims` held exactly 3 rows after the first run: `c_9001`
(`APPROVED`, `$4,200` — correctly collapsed from its two same-day updates,
not the intermediate `INVESTIGATING`/`$5,000` state), `c_9002` (`DENIED`),
`c_9004` (`FNOL`) — and **not** `c_9003`, confirming the delete-of-a-
not-yet-inserted-row edge case resolves exactly as designed. See
`docs/runbook.md` Design Notes.

**Done when:** after the change feed, `silver.claims` has `c_9001`(APPROVED,
$4,200), `c_9002`(DENIED), `c_9004`(FNOL), and NO `c_9003` — and a rerun is a
no-op. (Confirmed against a real Databricks job run.)
