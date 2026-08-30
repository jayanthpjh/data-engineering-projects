"""Airflow DAG — weekly lakehouse maintenance (OPTIMIZE / ANALYZE / VACUUM).

Separate from the batch pipeline on purpose: maintenance has a different
cadence and blast radius, and you don't want a VACUUM failure to look like a
data pipeline failure. Runs the statements in sql/maintenance/optimize_vacuum.sql
via a Databricks SQL warehouse.
"""
from __future__ import annotations
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator

WAREHOUSE_ID = Variable.get("ecom_databricks_warehouse_id", default_var=None)

MAINTENANCE_SQL = [
    "OPTIMIZE ecommerce.silver.orders ZORDER BY (order_id)",
    "OPTIMIZE ecommerce.gold.daily_sales ZORDER BY (order_date, category)",
    "OPTIMIZE ecommerce.gold.product_performance ZORDER BY (product_id)",
    "ANALYZE TABLE ecommerce.silver.orders COMPUTE STATISTICS",
    "VACUUM ecommerce.silver.orders",
    "VACUUM ecommerce.bronze.orders_changes",
    "VACUUM ecommerce.gold.daily_sales",
]

with DAG(
    dag_id="ecommerce_maintenance",
    description="Weekly OPTIMIZE/VACUUM/ANALYZE for the lakehouse",
    schedule="0 5 * * 0",               # 05:00 Sundays
    start_date=datetime(2026, 7, 29),
    catchup=False,
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["ecommerce", "lakehouse", "maintenance"],
) as dag:

    DatabricksSqlOperator(
        task_id="optimize_vacuum",
        databricks_conn_id="databricks_default",
        sql_warehouse_id=WAREHOUSE_ID,
        sql=MAINTENANCE_SQL,
    )
