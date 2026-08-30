# Phase 4 — Gold Serving Layer

**Goal:** business-level tables analysts/BI can query directly. This is where
the streaming and batch sides meet.

Code: `src/gold/gold_daily_sales.py`, `gold_product_performance.py`,
`gold_session_funnel.py`

## 4.1 gold.daily_sales
Join current-state `silver.orders` (CDC output) to `dim_products` for category;
exclude CANCELLED; aggregate revenue/units/orders per day per category.

## 4.2 gold.product_performance (the two-pipeline payoff)
Combines **streaming** clickstream (product views, add-to-carts) with
**batch/CDC** orders (purchases) into a `view → cart → purchase` funnel per
product, with `cart_rate` and `purchase_rate`. This table only makes sense
because clickstream is fresh *and* orders are correct — the reason both
pipelines exist.

## 4.3 gold.session_funnel
Pure streaming-side: rolls sessions into a daily conversion funnel
(sessions → with-cart → with-checkout, avg duration).

## 4.4 OPTIMIZE / ZORDER
Match physical layout to query patterns:
- `daily_sales` filtered by date+category → `ZORDER BY (order_date, category)`
- `product_performance` looked up by product → `ZORDER BY (product_id)`
Run via the maintenance DAG (`sql/maintenance/optimize_vacuum.sql`).

**Done when:** the three gold tables build and a couple of sample analyst
queries (top categories by revenue; worst cart-to-purchase products) return
sensible numbers.
