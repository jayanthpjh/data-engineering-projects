# Phase 1 — Streaming Ingestion (Auto Loader + rescued data column)

**Goal:** get quote/application JSON into a bronze Delta table continuously,
and **never drop an unexpected field**. This is Pipeline A.

Code: `src/bronze/stream_quotes_autoloader.py`

## 1.1 Land sample data
Put `data/sample/quotes/events_2026_08_01.json` in the raw zone
(`/Volumes/.../raw/quotes` on Free Edition, `abfss://...` on Azure). Prove the
path is readable before writing any stream.

## 1.2 Read-and-count (smallest working stream)
Start with a `readStream.format("cloudFiles")` that just counts rows to a
memory sink. Confirms Auto Loader sees the files and the schema location
works before committing to a table. (In the final code this collapses into
`build_stream()`.)

## 1.3 Write bronze Delta (schema inferred)
Add `.writeStream ... .toTable("insurance.bronze.quote_events")` with a
checkpoint. Auto Loader infers the schema from the first files and stores it
at `cloudFiles.schemaLocation`.

## 1.4 The rescued data column (the point of this phase)
```python
.option("rescuedDataColumn", "_rescued_data")
.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
.option("cloudFiles.schemaHints", "premium_estimate DOUBLE")
```
- **`_rescued_data`** captures any field that doesn't match the current
  schema (unknown key, or a value that can't be cast) as JSON, instead of
  dropping it.
- **`addNewColumns`** evolves the schema when brand-new columns appear (a new
  product/rider field rolls out, the stream restarts once, picks up the
  column, continues).
- **`schemaHints` on `premium_estimate`** is deliberate: without a hint,
  `inferColumnTypes=false` alone treats every column as a string, so a bad
  value never actually fails to cast — the rescued rate stays 0.0 even with
  real drift (see project 1's `docs/runbook.md` for how that surprised the
  first build). Pinning the one field underwriting can't afford to get wrong
  forces a genuine cast attempt.

Why both evolution and rescue: evolution handles *new* well-formed columns; the
rescued column is the safety net for everything else. Together, **no field is
ever silently lost**, and a rising rescued rate becomes an early-warning
signal (Phase 5 / Phase 8) — for a P&C insurer, the field that gets silently
dropped could be the one that makes a quote non-compliant, not just a broken
dashboard.

## 1.5 Checkpoint + `availableNow` for safe reruns
`.trigger(availableNow=True)` processes everything currently landed then
stops — ideal for demos and ADF-triggered micro-batches. The checkpoint makes
reruns exactly-once: already-processed files are skipped.

## Validated live (Databricks Free Edition, Track A)
`events_2026_08_02.json` seeded two new fields (`channel`, `rider_code`) and
one bad value (`"premium_estimate":"TBD"`). Live-confirmed: the new fields
evolved into the schema with zero rows rescued; the bad value hit the
`schemaHints`-forced cast failure and landed in `_rescued_data` — exactly one
row, `q_5003`, traced to its exact source file. See `docs/runbook.md` INC-1
for the full detection/resolution.

**Done when:** re-running the job after dropping a new file ingests only the
new file, a new well-formed field evolves in silently, and a genuinely bad
value in a hinted field lands in `_rescued_data` rather than corrupting a
premium calculation. (Confirmed against a real job run — not just reasoned
about — see `docs/runbook.md` INC-1.)
