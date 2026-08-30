# Phase 8 — Incident, RCA & Interview Wrap-up

**Goal:** exercise the whole system with a real incident, then package the
story. The seeded incident lives in the sample data.

## 8.1 Seed the incident (schema drift)
`data/sample/clickstream/events_2026_07_30.json` introduces new keys
(`device`, `ab_variant`) and a bad value (`"cart_value":"not_a_number"`). This
mimics the web team shipping new event fields without warning.

## 8.2 Detect
Auto Loader **evolves** for the clean new columns and **rescues** the bad value
into `_rescued_data`. The Phase 5 `clickstream_rescued_rate` check climbs; the
Phase 7 trend/alert fires. Crucially: **nothing was lost, and nothing broke
downstream** — the failure mode is a metric, not a 3am page.

## 8.3 Root cause
Query bronze for `_rescued_data IS NOT NULL`; you see exactly which field/value
drifted and from which `_source_file`. Contrast with a fixed-schema pipeline,
where those rows would have been dropped silently and the RCA would start from
"numbers look slightly off."

## 8.4 Fix + backfill
Add the new fields to the silver projection (they're already in bronze via
evolution), and, if a value needs correcting, reprocess from bronze — the
append-only bronze table is the replay source. No re-ingestion from the source
system required.

## 8.5 Postmortem
See `docs/runbook.md` for the running incident log (bugs actually hit while
building this). The template: symptom → detection → root cause → fix →
prevention.

## 8.5a Validated live, not just designed (Track A, Databricks Free Edition)
This scenario was actually run end-to-end against a real Databricks job, not
just written up in the abstract:
1. **Ran with the seeded drift present** (`events_2026_07_30.json`: new
   `device`/`ab_variant` columns, bad `cart_value:"not_a_number"`) — Auto
   Loader evolved the new columns and rescued the bad value; the DQ gate
   correctly **failed** on `clickstream_rescued_rate` (0.071 > 0.05
   threshold), matching real "detect via metric, not an outage" behavior.
2. **Root-caused from bronze**, per 8.3 — queried
   `_rescued_data IS NOT NULL` and confirmed the exact drifted field/value
   and source file, no data lost.
3. **"Fixed the upstream system"** — modeled by adding a clean day-3 file
   (`events_2026_07_31.json`) with no drift, plus a data-quality scoping fix
   so the gate measures the *current* batch instead of all-time history
   (see `docs/runbook.md` INC-7 — without this fix, the one resolved incident
   would have kept the gate red forever).
4. **Reran — gate correctly passed**, scoped to the new batch (`n=6`,
   `rate=0.0`), while the original incident stayed queryable in bronze for
   audit.
This intentional fail → root-cause → fix → recover sequence is the actual
incident-response loop this project demonstrates, not a scripted narrative.

Two more real bugs surfaced and were fixed during this same live-testing
pass, unrelated to the seeded drift scenario: a COPY INTO type-merge failure
that was silently masked by a non-idempotent fallback path (`docs/runbook.md`
INC-5/INC-6), and a Structured Streaming watermark-lag characteristic where
the newest session(s) in a batch don't appear until a later batch's data
arrives (`docs/runbook.md`, Design Notes) — confirmed correct behavior, not a
bug, by pushing a small day-4 file and watching the pending sessions flush.

## 8.6 Interview narrative
1. **Frame the contrast:** two data shapes → two pipelines (streaming + rescue
   vs. batch + CDC).
2. **Walk the medallion** bronze→silver→gold and *why* each boundary exists.
3. **Tell the CDC story:** append-only bronze, dedup-to-latest, idempotent
   MERGE with delete handling.
4. **Land the incident:** schema drift became a metric, not an outage, because
   of the rescued column — then RCA + backfill from bronze.
That sequence maps directly to ingestion, transformation, CDC, governance,
orchestration, monitoring, and production support.
