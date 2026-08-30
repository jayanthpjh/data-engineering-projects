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
