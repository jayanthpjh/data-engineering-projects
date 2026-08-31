"""Cloud Composer / Airflow DAG — weekly lakehouse maintenance
(OPTIMIZE / ANALYZE / VACUUM).

Separate from the batch pipeline on purpose: maintenance has a different
cadence and blast radius, and you don't want a VACUUM failure to look like a
data pipeline failure -- same reasoning as project 1's
ecommerce_maintenance DAG. Runs the statements in
sql/maintenance/optimize_vacuum.sql via a Databricks SQL warehouse.
"""
from __future__ import annotations
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator

WAREHOUSE_ID = Variable.get("logistics_databricks_warehouse_id", default_var=None)

MAINTENANCE_SQL = [
    "OPTIMIZE logistics.silver.orders ZORDER BY (order_id)",
    "OPTIMIZE logistics.silver.dim_customers ZORDER BY (customer_id)",
    "OPTIMIZE logistics.gold.daily_delivery_summary ZORDER BY (delivery_date, name)",
    "OPTIMIZE logistics.gold.order_fulfillment_summary ZORDER BY (region, status)",
    "ANALYZE TABLE logistics.silver.orders COMPUTE STATISTICS",
    "VACUUM logistics.silver.orders",
    "VACUUM logistics.bronze.order_changes",
    "VACUUM logistics.gold.daily_delivery_summary",
]

with DAG(
    dag_id="logistics_maintenance",
    description="Weekly OPTIMIZE/VACUUM/ANALYZE for the logistics lakehouse",
    schedule="0 5 * * 0",               # 05:00 Sundays
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["logistics", "lakehouse", "maintenance", "gcp"],
) as dag:

    DatabricksSqlOperator(
        task_id="optimize_vacuum",
        databricks_conn_id="databricks_default",
        sql_warehouse_id=WAREHOUSE_ID,
        sql=MAINTENANCE_SQL,
    )
