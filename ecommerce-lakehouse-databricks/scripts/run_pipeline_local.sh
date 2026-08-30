#!/usr/bin/env bash
# Runs the whole batch build order locally IF you have pyspark+delta installed
# (uncomment them in requirements.txt). For real runs use Databricks (Track A/B).
set -euo pipefail
cd "$(dirname "$0")/.."
export PIPELINE_PROFILE="${PIPELINE_PROFILE:-free_edition}"
python3 src/bronze/batch_orders_ingest.py
python3 src/silver/silver_orders_cdc.py
python3 src/silver/dim_products.py
python3 src/silver/dim_users.py
python3 src/gold/gold_daily_sales.py
python3 src/gold/gold_product_performance.py
python3 src/dq/validation_rules.py
echo "Batch build complete."
