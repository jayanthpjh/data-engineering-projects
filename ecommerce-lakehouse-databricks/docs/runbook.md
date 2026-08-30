# Runbook — E-Commerce Lakehouse

Operational reference. Check here first when something breaks.

**A note on the incident log below:** INC-1 through INC-4 are *illustrative*
— written to show the symptom → cause → fix → prevention format this project
uses, in scenarios a lakehouse like this commonly hits. **INC-5 through
INC-8 are real** — bugs actually hit, root-caused, fixed, and re-validated
live against a running Databricks job while building and testing this
project (see the commit history / `docs/phases/08-phase8-incident-and-wrapup.md`
§8.5a for how each was confirmed). If you're evaluating this project's
production-readiness rather than reading it as a tutorial, INC-5 onward is
the part that demonstrates real debugging, not just design.

## Quick reference
| Symptom | Likely cause | First move |
|---|---|---|
| Stream reprocesses everything | checkpoint deleted/moved | restore checkpoint path in `conf/pipeline_config.yaml`; never delete `_checkpoints` |
| New clickstream field missing in bronze | schema evolution didn't trigger | check `cloudFiles.schemaLocation`; confirm `schemaEvolutionMode=addNewColumns`; the value is likely in `_rescued_data` |
| `silver.orders` double-counts | MERGE key wrong or dedup skipped | verify `row_number` dedup ran and merge key is `order_id` |
| Deleted order still present | `op='D'` not handled | confirm `whenMatchedDelete(condition="s.op='D'")` |
| CDC rerun changes counts | not idempotent | check the `_updated_ts` high-watermark filter |
| DQ gate fails on rescued rate | upstream schema drift | query `bronze.clickstream_events WHERE _rescued_data IS NOT NULL` |
| Airflow task can't reach Databricks | connection/token | verify `databricks_default` conn + PAT not expired |
| COPY INTO fails with `DELTA_MERGE_INCOMPATIBLE_DATATYPE` | CSV source read as all-STRING, target column typed | CAST every column in the COPY INTO SELECT to its target type (INC-6) |
| Newest session(s) missing from `silver.clickstream_sessions` / `gold.session_funnel` | watermark hasn't passed that window's end yet | expected — see Design Notes below, not a bug |
| DQ rescued-rate check fails forever after a drift incident is fixed | check scoped to all-time history | scope to latest `_ingest_ts` batch only (INC-7) |

## Incident log

### INC-1 — Stream re-ingested all files after a "cleanup" *(illustrative)*
**Symptom:** row counts doubled overnight.
**Cause:** the `_checkpoints` folder was deleted during storage tidy-up, so
Auto Loader lost its file-tracking state and reprocessed everything.
**Fix:** restore from Delta time travel / dedup bronze on `event_id`; treat
checkpoint paths as sacred (now gitignored + documented).
**Prevention:** `event_id` uniqueness DQ check; checkpoint paths centralized in
config.

### INC-2 — Orders delete didn't apply *(illustrative)*
**Symptom:** a cancelled order kept showing in `gold.daily_sales`.
**Cause:** first MERGE version only had matched-update / not-matched-insert; no
delete clause, so `op='D'` rows updated status to CANCELLED but the gold filter
was on a stale build.
**Fix:** added `whenMatchedDelete(condition="s.op='D'")`; rebuilt gold.
**Prevention:** DQ reconciliation of silver current-count vs. net changes.

### INC-3 — Duplicate order in silver after a busy day *(illustrative)*
**Symptom:** two rows for one `order_id`.
**Cause:** the change feed carried multiple changes for that order in one batch;
the early version merged all of them, and ordering was non-deterministic.
**Fix:** dedup-to-latest via `row_number()` over `_change_ts` before MERGE.
**Prevention:** unit test with a multi-change batch (o_5001 in the sample).

### INC-4 — Schema drift (the Phase 8 incident) *(illustrative)*
**Symptom:** analyst noticed a new `ab_variant` dimension "missing".
**Cause:** web team added `device` / `ab_variant`; also sent
`cart_value="not_a_number"`.
**Detection:** `clickstream_rescued_rate` climbed; nothing was dropped.
**Fix:** evolved columns auto-added; projected them into silver; bad value left
in `_rescued_data` for follow-up. Backfilled from bronze.
**Prevention:** rescued-rate alarm (Phase 7) + this runbook entry.

### INC-5 — COPY INTO silently never ran; bronze filled with duplicates *(real, live-validated)*
**Symptom:** `bronze.orders_changes` had 24 rows for an 8-row change feed (3x
duplication across three job runs).
**Cause:** the COPY INTO column list was derived by splitting the DDL string
on commas (`ORDERS_DDL.split(',')`). `DECIMAL(18,2)` contains a comma, so the
split produced a malformed column list (`..., amount, 2), status, ...`).
COPY INTO threw on every run and silently fell back to the `spark.read`
append path, which is NOT idempotent — every rerun re-appended the full file.
**Detection:** row counts on `bronze.orders_changes` were 3x the source CSV
row count; the `try/except` around COPY INTO was masking the real error in
the job log.
**Fix:** replaced the derived column list with an explicit
`ORDERS_COLUMNS` list in `src/bronze/batch_orders_ingest.py`.
**Prevention:** never derive a SQL column list by string-splitting a DDL
literal that can contain commas inside a type; the explicit list is the
source of truth for both the CREATE TABLE and the COPY INTO SELECT.

### INC-6 — COPY INTO still failing after INC-5: `DELTA_MERGE_INCOMPATIBLE_DATATYPE` *(real, live-validated)*
**Symptom:** after fixing INC-5, COPY INTO still threw and still fell back to
the non-idempotent append path — `Failed to merge incompatible data types
TimestampType and StringType` on `_change_ts`.
**Cause:** COPY INTO's own CSV reader (`FORMAT_OPTIONS 'inferSchema'='false'`)
infers every source column as `STRING`. Unlike the `spark.read` fallback
(which applies `.schema(ORDERS_DDL)` explicitly), COPY INTO's `SELECT` had no
declared types, so Delta compared the incoming all-STRING projection against
`bronze.orders_changes`'s typed columns (`_change_ts TIMESTAMP`, `quantity
INT`, `amount DECIMAL(18,2)`, `order_ts TIMESTAMP`) during its schema-merge
check and refused — `STRING` doesn't auto-widen to `TIMESTAMP`.
**Detection:** validated live — truncated `bronze.orders_changes`, redeployed,
and reran; confirmed by the job log switching from "COPY INTO unavailable...
falling back" to "COPY INTO complete", and by `SELECT count(*), count(DISTINCT
order_id, op, _change_ts)` returning equal totals (8 = 8, matching the 3 + 5
source rows across the two sample order files) with no duplicates.
**Fix:** `CAST` every column to its target type inside the COPY INTO `SELECT`
so the source projection already matches the destination schema exactly —
nothing left for Delta to merge.
**Prevention:** when a COPY INTO target table has non-STRING columns, always
CAST explicitly in the SELECT rather than relying on implicit type
coercion; don't trust the `try/except` fallback to mean "COPY INTO worked" —
it means "COPY INTO worked OR silently degraded to a non-idempotent path",
which is worse than a hard failure.

### INC-7 — DQ rescued-rate check would have blocked forever after a fixed incident *(real, live-validated)*
**Symptom (caught before it shipped):** while validating the Phase 8 schema-
drift scenario, once the upstream data was fixed (clean day-3 clickstream
file), the `clickstream_rescued_rate` check would still see the original
drifted rows if scoped to `bronze.clickstream_events`'s entire history —
`rate` would stay above threshold forever, even though the incident was
resolved.
**Cause:** the original check ran `WHERE _rescued_data IS NOT NULL` over the
full table, conflating "ever had rescued rows" with "is currently drifting."
**Fix:** scoped the check to the latest ingest batch only — filter to rows
matching `MAX(_ingest_ts)` — which required `stream_clickstream_autoloader.py`
to stamp one deterministic Python-captured timestamp per run instead of
`F.current_timestamp()` (which assigns a different value per row/task,
making "the latest batch" unqueryable).
**Detection/validation (live):** reran with the original drifted day-2 file
present — gate correctly FAILED (`clickstream_rescued_rate` rate 0.071 over
all-time, 1 of 14 rows). Added a clean day-3 file, reran — gate correctly
PASSED, scoped to just that batch (`n=6`, `rate=0.0`), with the day-2 incident
rows still on record in bronze for audit but no longer blocking the gate.
This intentional fail-then-recover sequence mirrors a real "detect, confirm
root cause, ship the fix, verify recovery" DQ workflow rather than a check
that only ever runs once.
**Prevention:** DQ checks meant to catch *current* drift should scope to the
current batch/run, not lifetime history — an all-time check answers "did this
ever happen," not "is this happening now."

### INC-8 — Local pyspark logic hits four Databricks-job-specific restrictions on first real run *(real, live-validated)*
Four small, unrelated failures surfaced together the first time the code ran
as an actual Databricks job (as opposed to being reasoned about locally) —
worth grouping since they're all instances of the same lesson: code that
looks correct in the abstract can still assume things a managed job
environment doesn't provide.
- **`NameError: __file__ not defined`** — `spark_python_task` entry points run
  via `exec(compile(source, filename, "exec"))`, which never sets `__file__`.
  Fixed with a `globals().get("__file__") or sys._getframe().f_code.co_filename`
  fallback in every entry-point module.
- **`input_file_name()` unsupported under Unity Catalog** — replaced with
  `_metadata.file_path`.
- **`countDistinct()` not supported on a streaming aggregate** — replaced with
  `approx_count_distinct()` in `silver_clickstream.py`.
- **`TABLE_OR_VIEW_NOT_FOUND` for `bronze.products` / `bronze.users`** — the
  reference CSVs were uploaded to the landing volume but nothing ever loaded
  them into tables; it was a documented manual step that was never actually
  wired into the job. Fixed by writing `src/bronze/batch_reference_ingest.py`
  and adding it as a real DAB task dependency for the two dim builds.
**Prevention:** none of these are catchable by local unit tests against
plain PySpark — they only show up running as an actual Databricks job task
against Unity Catalog and a real streaming source. Track A (Free Edition) is
cheap enough that this project treats "run it for real" as a required step,
not an optional one.

## Design notes (expected behavior, not incidents)

### Newest session(s) can lag behind by design (watermark delay)
`silver_clickstream_sessions` uses `withWatermark("event_ts", "2 hours")` with
append-mode windowed aggregation. A window only emits once the watermark has
passed its end, and the watermark only advances based on the max event time
*seen so far* — so the most recent session(s) in any given upload routinely
won't appear in `silver.clickstream_sessions` / `gold.session_funnel` until a
**later** batch's data pushes the watermark far enough forward. Concretely:
adding a day-3 clickstream file (max event time `10:16:20`) advanced the
watermark to `08:16:20` — 14 minutes short of closing day-3's last session
window (`[08:00, 08:30)`). The session only flushed once a day-4 file (a
single event at `2026-08-01T09:00:00Z`) pushed the watermark to
`2026-08-01T07:00:00Z`. This is correct, standard Structured Streaming
behavior, not a bug — in production terms, "yesterday's last session becomes
queryable once today's batch runs." Don't "fix" this by shortening the
watermark without understanding the late-data tradeoff it exists to protect.
