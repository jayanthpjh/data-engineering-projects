# Phase 8 — Incident, RCA & Interview Wrap-up

**Goal:** exercise the whole system with a real incident, then package the
story. The seeded incident lives in the sample data — and unlike project 1,
this project's INC-1 was hit and resolved on the very first live run,
because the lessons from project 1's real bugs were already designed in.

## 8.1 Seed the incident (schema drift)
`data/sample/quotes/events_2026_08_02.json` introduces two new keys
(`channel`, `rider_code`) and a bad value
(`"premium_estimate":"TBD"` on `evt_2009`). This mimics underwriting
shipping new product/rider fields without warning data eng.

## 8.2 Detect
Auto Loader **evolves** for the clean new columns and **rescues** the bad
value into `_rescued_data`. The Phase 5 `quote_rescued_rate` check climbs;
in a fully built Phase 7, the trend/alert would fire. Crucially: **nothing
was lost, and nothing broke downstream** — the failure mode is a metric
(and, on Track A, a job task failure), not a mispriced policy shipped
silently.

## 8.3 Root cause
Query bronze for `_rescued_data IS NOT NULL`; you see exactly which
field/value drifted and from which `_source_file`. Contrast with a
fixed-schema pipeline, where those rows would have been dropped silently and
the RCA would start from "premiums look slightly off."

## 8.4 Fix + backfill
New well-formed fields are already in bronze via evolution — no fix needed.
The bad value is a genuine upstream data problem (not a pipeline bug): it
stays in `_rescued_data` for follow-up with underwriting, and downstream
gold correctly excludes it from any premium math rather than guessing.

## 8.5 Postmortem
See `docs/runbook.md` for the real incident log. Same template as project 1:
symptom → detection → root cause → resolution → prevention — and, following
the lesson from project 1's runbook header note, every entry here is real;
there is no illustrative/real split to keep straight.

## 8.5a Validated live, not just designed (Track A, Databricks Free Edition)
This scenario was actually run end-to-end against a real Databricks job:
1. **The very first live run failed** at `data_quality_gate`:
   `quote_rescued_rate` measured `0.0909` (1 of 11 rows) against the `0.05`
   threshold — all 11 other tasks (bronze/silver/gold) had already
   succeeded; only the gate tripped.
2. **Root-caused from bronze**, per 8.3 — confirmed the single rescued row
   was `q_5003` from `events_2026_08_02.json`, carrying the raw
   `"premium_estimate":"TBD"` value.
3. **"Fixed the upstream system"** — modeled by landing a clean day-3 file
   (`events_2026_08_03.json`, 8 rows), no drift.
4. **Reran — gate correctly passed**, scoped to the new batch (`0/8`,
   `rate=0.0`), while the original incident stayed queryable in bronze for
   audit. Because the latest-batch-only scoping (project 1's INC-7 lesson)
   was already in the code from day one, this project needed no separate
   "fix the DQ check itself" step — the fail → root-cause → recover loop
   worked correctly the first time.

Two more things were validated in this same live-testing pass, neither of
which was a code bug:
- **CDC dedup + delete semantics**, confirmed correct via the sample claims
  data (`silver.claims` = 3 rows, not 4 — `c_9003`'s create-then-withdraw
  history landed in one batch and correctly left no trace in silver; see
  `docs/runbook.md` Design Notes).
- **Structured Streaming watermark lag** on `silver.quote_funnel_events`,
  confirmed across three live runs (3/6 quotes → 5/6 → 6/6, closed out with a
  day-4 nudge event) — the same characteristic project 1 hit, now observed
  in a second, independent pipeline, which is some evidence it's a general
  property of windowed streaming aggregation rather than something specific
  to project 1's session logic.

## 8.6 Interview narrative
1. **Frame the contrast — twice:** two data shapes → two pipelines
   (streaming + rescue vs. batch + CDC), same as project 1; and two clouds →
   one set of Databricks/Delta/Unity Catalog mechanics that didn't need to
   change, only the storage/identity/orchestration layer around them (S3 →
   ADLS Gen2, IAM instance profile → Managed Identity, Airflow → ADF).
2. **Walk the medallion** bronze→silver→gold and *why* each boundary exists,
   including the domain-specific asymmetry in Phase 4 (streaming feeds the
   revenue-shaped gold table here, batch/CDC did in project 1 — because
   binding happens in the quoting flow, not in claims).
3. **Tell the CDC story:** append-only bronze, dedup-to-latest, idempotent
   MERGE with delete handling — plus the "not every valid MERGE outcome
   leaves a trace" nuance surfaced by `c_9003`.
4. **Land the incident:** schema drift became a metric, not a mispriced
   quote, because of the rescued column — then RCA from bronze, with the
   DQ gate's fail→recover loop working correctly on the very first attempt
   because project 1's lessons were already applied.
That sequence maps directly to ingestion, transformation, CDC, governance,
orchestration design, and production support — with the added "I ported a
proven pattern to a new cloud and a new domain, and knew exactly which
lessons to carry over" story project 1 alone doesn't tell.
