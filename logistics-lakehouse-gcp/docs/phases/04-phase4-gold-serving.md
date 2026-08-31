# Phase 4 — Gold Serving Layer

**Goal:** business-level tables reporting tools can query directly. This is
where the streaming and batch sides meet.

Code: `src/gold/gold_daily_delivery_summary.py`,
`gold_order_fulfillment_summary.py`, `gold_shipment_funnel.py`

## 4.1 gold.daily_delivery_summary (the two-pipeline payoff)
Sourced from **`silver.shipment_funnel_events`** (the streaming side), not
`silver.orders` — a delivery's actual timing is a scan-event fact the
carrier's tracking system owns, not the order-management system's internal
status field. Joins to `dim_carriers` for carrier name/service level,
aggregates deliveries + avg transit hours + avg peak temperature per
day/carrier. This is the reverse of project 1's asymmetry (there, the
batch/CDC side fed the headline revenue number) and the same asymmetry as
project 2's premium-written number.

## 4.2 gold.order_fulfillment_summary
Pure batch/CDC-side: rolls current-state `silver.orders` into order
volume / avg order value by warehouse region and status — the CDC
pipeline's counterpart to the delivery-timing table.

## 4.3 gold.shipment_funnel
Pure streaming-side: rolls `silver.shipment_funnel_events` into a daily
pickup → transit → delivery conversion funnel with rates, same shape as
project 1's `gold_session_funnel.py` and project 2's
`gold_quote_to_bind_funnel.py`.

## 4.4 OPTIMIZE / ZORDER
Matched to query patterns via `logistics_maintenance` (weekly Cloud
Composer DAG, `DatabricksSqlOperator` against a SQL warehouse — kept
separate from the batch pipeline DAG so a VACUUM failure never looks like a
data pipeline failure):
```sql
OPTIMIZE logistics.silver.orders ZORDER BY (order_id)
OPTIMIZE logistics.gold.daily_delivery_summary ZORDER BY (delivery_date, name)
OPTIMIZE logistics.gold.order_fulfillment_summary ZORDER BY (region, status)
```

**Done when:** all three gold tables build with sensible numbers — confirmed
live via a real Cloud Composer run:
`gold.order_fulfillment_summary=3`, `gold.daily_delivery_summary=3`,
`gold.shipment_funnel=3` rows, all non-zero, all traced back to the same
run's real bronze/silver data (`docs/runbook.md` INC-3).
