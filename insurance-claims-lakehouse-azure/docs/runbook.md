# Runbook — Insurance Claims & Quoting Lakehouse

Operational reference. Check here first when something breaks.

**A note on this incident log:** unlike `ecommerce-lakehouse-databricks`
(this project's sibling, which mixed illustrative and real incidents), every
entry below is real — actually hit, root-caused, and re-validated live
against a running Databricks Free Edition job while building this project.
The lessons from project 1's real incidents (INC-5 through INC-8 there) were
already baked into this project's code from day one, which is why this
project's first real live run surfaced no code bugs — only expected
behaviors worth documenting so nobody else has to rediscover them.

## Quick reference
| Symptom | Likely cause | First move |
|---|---|---|
| `data_quality_gate` fails on `quote_rescued_rate` | upstream schema/value drift on the latest batch | query `bronze.quote_events WHERE _rescued_data IS NOT NULL`, filter to `MAX(_ingest_ts)` |
| New quote field (e.g. `channel`, `rider_code`) missing in bronze | schema evolution didn't trigger | check `cloudFiles.schemaLocation`; confirm `schemaEvolutionMode=addNewColumns`; a genuinely bad *value* (not a new field) lands in `_rescued_data` instead |
| `silver.claims` shows a stale status for a claim | CDC dedup picked the wrong row | verify the `row_number()` window orders by `_change_ts DESC`, not ingest order |
| A withdrawn (`op='D'`) claim never appears in `silver.claims` at all, even briefly | its create+withdraw history landed in the same batch, before any row existed to delete | expected — see Design Notes below, not a bug |
| Newest quote(s) missing from `silver.quote_funnel_events` | watermark hasn't passed that window's end yet | expected — see Design Notes below, not a bug |
| DQ rescued-rate check fails forever after a drift incident is resolved | check scoped to all-time history instead of the latest batch | scope to `MAX(_ingest_ts)` (see INC-1) |
| ADF pipeline can't reach Databricks | Linked Service auth/token | verify the Databricks Linked Service PAT/MSI hasn't expired |
| COPY INTO fails with `DELTA_MERGE_INCOMPATIBLE_DATATYPE` | CSV source read as all-STRING, target column typed | CAST every column in the COPY INTO SELECT (already baked in from day one here — see `src/bronze/batch_claims_ingest.py`) |

## Incident log

### INC-1 — DQ gate correctly blocked a bad upstream value on the very first live run *(real, live-validated)*
**Symptom:** the first `insurance_track_a_build` run failed at the
`data_quality_gate` task: `ValueError: Data quality failed:
quote_rescued_rate`. All 11 other tasks (bronze/silver/gold) had succeeded;
only the gate tripped.
**Cause:** `data/sample/quotes/events_2026_08_02.json` was seeded with two
new fields (`channel`, `rider_code`) and one bad value
(`evt_2009`'s `"premium_estimate":"TBD"`). Both days of quote data landed
before the bundle's first run, so Auto Loader processed them as one ingest
batch. The new fields evolved into the schema cleanly (harmless — Auto
Loader's `addNewColumns` handled them, nothing rescued). The bad value did
not: `cloudFiles.schemaHints = "premium_estimate DOUBLE"` forces a real cast
attempt on that field, `"TBD"` can't cast to `DOUBLE`, so the whole row
landed in `_rescued_data` instead of silently becoming `null`.
**Detection (live):** `SELECT quote_id, _source_file, _rescued_data FROM
bronze.quote_events WHERE _rescued_data IS NOT NULL` returned exactly one
row — `q_5003` from `events_2026_08_02.json`, with `_rescued_data` capturing
`{"premium_estimate":"TBD", ...}`. That batch's rescued rate was 1/11 = 9.1%,
over the 5% threshold — confirmed via `SELECT count(*), sum(rescued)... FROM
bronze.quote_events`.
**Resolution:** not a code fix — this is the gate doing its job on genuinely
bad upstream data. A clean day-3 file (`events_2026_08_03.json`, 8 rows) was
landed and the bundle rerun. Because the check scopes to `MAX(_ingest_ts)`
only (not lifetime history), the new batch's rate was 0/8 = 0.0% and the
gate passed — while `q_5003`'s bad row is still sitting in `bronze` for
audit/follow-up, never dropped or silently corrected.
**Prevention:** this is project 1's INC-7 lesson (`ecommerce-lakehouse-databricks`'s
DQ check originally scoped to all-time history, which would have blocked the
gate forever after this exact scenario), applied here from day one instead
of being rediscovered live. The distinction this incident also confirms:
`schemaHints` + `rescuedDataColumn` together let a pipeline tell "a new
field arrived" (evolve, harmless) apart from "a hinted field got a value
that can't be cast" (rescue, real problem) — without either one silently
becoming a wrong-typed null.

## Design notes (expected behavior, not incidents)

### Newest quote(s) can lag behind by design (watermark delay)
`silver_quote_funnel` uses `withWatermark("event_ts", "2 hours")` with
append-mode 30-minute windowed aggregation — same mechanism as project 1's
`silver_clickstream_sessions`, applied here to quotes instead of sessions. A
window only emits once the watermark passes its end, and the watermark only
advances based on the max event time seen *so far in that run* — so the most
recent quote(s) in any given upload routinely won't appear in
`silver.quote_funnel_events` until a **later** run's data pushes the
watermark past their window.

Confirmed live, run by run:
- **Run 1** (day 1 + day 2 quote files landed together, max event `2026-08-02T13:02:00Z`)
  → watermark advanced to `2026-08-02T11:02:00Z` → only `q_5001`, `q_5002`,
  `q_5003` emitted (their windows close before that watermark); `q_5004`'s
  `[13:00, 13:30)` window stayed open.
- **Run 2** (day 3 added, max event `2026-08-03T14:10:00Z`) → watermark
  advanced to `2026-08-03T12:10:00Z` → this closed `q_5004`'s and `q_5005`'s
  windows (5/6 emitted); `q_5006`'s `[14:00, 14:30)` window was still open.
- **Run 3** (a single day-4 nudge event, `2026-08-04T09:00:00Z`) → watermark
  advanced to `2026-08-04T07:00:00Z` → closed `q_5006`'s window. All 6 real
  quotes now present in `silver.quote_funnel_events`, matching source data
  exactly (verified `did_select_coverage`/`did_submit_application`/`did_bind`/
  `premium_estimate` per quote against the sample JSON). The nudge event's
  own quote (`q_5007`) is itself still pending — correct, and harmless, since
  it exists only to advance the watermark.

This is correct, standard Structured Streaming behavior, not a bug — in
production terms, "the last quote from today becomes queryable once
tomorrow's batch runs." Don't "fix" this by shortening the watermark without
understanding the late-data tradeoff it exists to protect.

### A claim whose full history (create + withdraw) lands in one batch leaves no trace in silver
`silver.claims` is built by CDC MERGE, deduped to the latest change per
`claim_id` via `row_number()` before the merge runs — same pattern as
project 1's `silver.orders`. Live-validated with the sample claims data:
- `c_9001` had two same-day updates (`INVESTIGATING` at 08:00,
  `APPROVED` at 15:30 on day 2); dedup correctly collapsed to the latest
  only — `silver.claims` shows `c_9001` as `APPROVED`, reserve `$4,200`, not
  the intermediate `INVESTIGATING`/`$5,000` state. This is the intended
  "current state" contract.
- `c_9003` was inserted (`op='I'`) on day 1 and withdrawn (`op='D'`) on day
  2 — but since both days' change files landed before the first-ever run,
  bronze's dedup-to-latest-per-batch step picked only the delete row for
  `c_9003` going into the MERGE. `whenMatchedDelete` requires an existing
  target row, and `silver.claims` was empty on this first run, so the delete
  correctly no-ops; `whenNotMatchedInsert` explicitly excludes `op='D'` rows,
  so nothing gets inserted either. Net effect: `c_9003` never appears in
  `silver.claims` at all — confirmed live (`silver.claims` held exactly 3
  rows: `c_9001`, `c_9002`, `c_9004` — not 4).

This is correct "current state" semantics — a claim that was created and
withdrawn before silver ever saw either event has no current state to show —
and `bronze.claims_changes` (append-only) still has the full `I`/`D` history
for audit or replay. But it's worth being explicit about: a monitoring
dashboard built only against `silver.claims` would never show any evidence
`c_9003` existed. Anyone needing "claims opened and later withdrawn" as a
metric should query `bronze.claims_changes` directly, not `silver.claims`.
