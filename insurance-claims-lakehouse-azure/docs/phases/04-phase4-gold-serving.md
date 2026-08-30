# Phase 4 — Gold Serving Layer

**Goal:** business-level tables analysts/BI can query directly. This is where
the streaming and batch sides meet — with a deliberate asymmetry from
project 1.

Code: `src/gold/gold_daily_bind_summary.py`, `gold_claims_summary.py`,
`gold_quote_to_bind_funnel.py`

## 4.1 gold.daily_bind_summary — the design asymmetry, explained
Sourced from `silver.quote_funnel_events` (the **streaming** pipeline),
filtered to `did_bind = 1`, joined to `dim_products` for category, aggregated
into policies-bound + premium-written per day per category. In project 1,
the equivalent "revenue" table (`gold.daily_sales`) was fed by the
batch/CDC pipeline (`orders.amount`). Here it's the opposite: binding
happens at the point of sale, inside the quoting flow — so
`premium_estimate` on a `bound` event is the closest thing this project has
to an authoritative written-premium figure. Claims (this project's CDC
pipeline) track the *liability* side — reserves and payouts — not premium.
That's domain-accurate, not an inconsistency with project 1's pattern.

## 4.2 gold.claims_summary
Pure batch/CDC-side: rolls `silver.claims` (current state) into claim
volume, avg reserve, and avg/total payout by `claim_type` + `status`. This
project's counterpart to `gold.daily_bind_summary` — claims track cost,
quotes/binds track revenue.

## 4.3 gold.quote_to_bind_funnel
Pure streaming-side: rolls `silver.quote_funnel_events` into a daily
quote-to-bind conversion funnel (quotes → coverage selected → submitted →
bound, with conversion rates at each step) — same shape as project 1's
`gold.session_funnel`.

## 4.4 OPTIMIZE / ZORDER
Match physical layout to query patterns:
- `claims_summary` grouped by `claim_type`/`status` →
  `ZORDER BY (claim_type, status)`
- `daily_bind_summary` filtered by date+category →
  `ZORDER BY (bind_date, category)`
Run via the ADF maintenance pipeline (`sql/maintenance/optimize_vacuum.sql`).

## Validated live (Databricks Free Edition, Track A)
All three gold tables built successfully off the sample data:
`gold.daily_bind_summary` (2 rows — one per bound-quote category),
`gold.claims_summary` (3 rows — one per distinct claim_type/status
combination in the live `silver.claims`), `gold.quote_to_bind_funnel` (3
rows — one per day of quote activity).

**Done when:** the three gold tables build and a couple of sample analyst
queries (premium written by category and day; claims summary by type/status)
return sensible numbers. (Confirmed against a real Databricks job run.)
