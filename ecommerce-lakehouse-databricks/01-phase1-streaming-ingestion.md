# Phase 1 — Streaming Ingestion (Auto Loader + rescued data column)

**Goal:** get clickstream JSON into a bronze Delta table continuously, and
**never drop an unexpected field**. This is Pipeline A.

Code: `src/bronze/stream_clickstream_autoloader.py`

## 1.1 Land sample data
Put `data/sample/clickstream/events_2026_07_29.json` in the raw zone
(`/Volumes/.../raw/clickstream` on Free Edition, `s3://.../raw/clickstream` on
AWS). Prove the path is readable before writing any stream.

## 1.2 Read-and-count (smallest working stream)
Start with a `readStream.format("cloudFiles")` that just counts rows to a memory
sink. Confirms Auto Loader sees the files and the schema location works before
you commit to a table. (In the final code this collapses into `build_stream()`.)

## 1.3 Write bronze Delta (schema inferred)
Add `.writeStream ... .toTable("ecommerce.bronze.clickstream_events")` with a
checkpoint. Auto Loader infers the schema from the first files and stores it at
`cloudFiles.schemaLocation`.

## 1.4 The rescued data column (the point of this phase)
```python
.option("rescuedDataColumn", "_rescued_data")
.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
```
- **`_rescued_data`** captures any field that doesn't match the current schema
  (unknown key, or a value that can't be cast) as JSON, instead of dropping it.
- **`addNewColumns`** evolves the schema when brand-new columns appear (the
  stream restarts once, picks up the new column, continues).

Why both: evolution handles *new* well-formed columns; the rescued column is
the safety net for everything else (type mismatches, deeply nested oddities).
Together, **no field is ever silently lost** — and a rising rescued rate
becomes an early-warning signal (Phase 5 / Phase 8).

Test it: `events_2026_07_29.json` has an `evt_1005` row with an extra
`referrer` key not in the initial schema → it shows up in `_rescued_data`.

## 1.5 Checkpoint + `availableNow` for safe reruns
`.trigger(availableNow=True)` processes everything currently landed then stops
— ideal for demos and Airflow-triggered micro-batches. The checkpoint makes
reruns exactly-once: already-processed files are skipped.

**Done when:** re-running the job after dropping a new file ingests only the
new file, and an unexpected field lands in `_rescued_data` rather than vanishing.
