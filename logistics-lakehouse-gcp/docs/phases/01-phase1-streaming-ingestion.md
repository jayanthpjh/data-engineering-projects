# Phase 1 — Streaming Ingestion (Auto Loader + rescued data column)

**Goal:** get shipment-tracking scan events into a bronze Delta table
continuously, and **never drop an unexpected field or a bad reading**. This
is Pipeline A.

Code: `src/bronze/stream_shipments_autoloader.py`

## 1.1 Land sample data
Put `data/sample/shipments/events_2026_08_01.json` in the raw zone
(`gs://logistics-lakehouse-raw/raw/shipments` on real GCP, a UC Volume path
on Free Edition). Prove the path is readable before writing any stream.

## 1.2 Read-and-count (smallest working stream)
Start with a `readStream.format("cloudFiles")` that just counts rows to a
memory sink — confirms Auto Loader sees the files and the schema location
works before committing to a table.

## 1.3 Write bronze Delta (schema inferred)
Add `.writeStream ... .toTable("logistics.bronze.shipment_events")` with a
checkpoint. `cloudFiles.inferColumnTypes = false` keeps every field a
string by default — safe, since a string never fails to parse.

## 1.4 The rescued data column + a schema hint (the point of this phase)
```python
.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
.option("rescuedDataColumn", "_rescued_data")
.option("cloudFiles.schemaHints", "temperature_c DOUBLE")
```
- **`addNewColumns`** absorbs genuinely new fields (a new carrier
  integration adding `customs_status`) without incident.
- **`schemaHints`** pins `temperature_c` to `DOUBLE` specifically — without
  it, a bad cold-chain sensor reading like `"ERR"` would just be inferred as
  a harmless string and never actually exercise the rescue mechanism. With
  the hint, the cast genuinely fails and `"ERR"` lands in `_rescued_data`
  instead of silently corrupting or dropping the reading.

Together: an unrecognized *new field* → schema evolution; a *bad value in a
field we've pinned the type of* → rescue. Never a silent drop either way.

## 1.5 Checkpoint location — real incident (INC-1)
The obvious choice — checkpoint/schema-tracking on the external GCS bucket
alongside the raw data — **fails on real GCP**: this workspace tier's
serverless network policy blocks Structured Streaming's checkpoint file
manager, which authenticates via a raw Hadoop GCS connector rather than
Unity Catalog's credentialed path. Checkpoints and Auto Loader's schema log
live on a **Unity Catalog Volume** instead
(`/Volumes/logistics/bronze/checkpoints/...`), which never touches that
blocked code path. Full diagnosis (including the disproven "maybe it's
`spark_python_task` vs `notebook_task`" hypothesis) in `docs/runbook.md`
INC-1.

**Done when:** re-running the job after dropping a new file ingests only
the new file, a new field like `customs_status` is absorbed without
incident, and a malformed `temperature_c` value (real example: `evt_3009`,
`"ERR"`) lands in `_rescued_data` with `temperature_c = NULL` on that row —
confirmed live against real GCS, not just reasoned about (`docs/runbook.md`
INC-2).
