"""Airflow DAG — daily BATCH pipeline for the e-commerce lakehouse.

Orchestrates ONLY the batch + CDC side (the clickstream stream runs
continuously as a supervised Databricks job, not on a schedule — putting a
long-running stream inside a daily DAG is an anti-pattern).

Flow:
    bronze_orders_ingest -> silver_orders_cdc -> [dim_products, dim_users]
      -> gold_daily_sales, gold_product_performance -> data_quality_gate

Each task is a Databricks run submitted via the Databricks provider. Set the
notebook/py paths and cluster in the Airflow Variables noted below, or point
`existing_cluster_id` at a running cluster.

Requires: apache-airflow-providers-databricks, an Airflow connection
`databricks_default` (host + token), and the src/ files deployed to the
workspace (Databricks Repos) at DATABRICKS_REPO_PATH.
"""
from __future__ import annotations
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

# --- deployment-specific settings (override via Airflow Variables/UI) ---
REPO_PATH = Variable.get("ecom_databricks_repo_path", default_var="/Repos/ecom/ecommerce-lakehouse-databricks")
EXISTING_CLUSTER_ID = Variable.get("ecom_databricks_cluster_id", default_var=None)

# On serverless / job clusters you'd supply new_cluster instead. Keep it simple:
JOB_CLUSTER = {
    "spark_version": "15.4.x-scala2.12",
    "node_type_id": "m5d.large",
    "num_workers": 1,
    "aws_attributes": {"availability": "SPOT_WITH_FALLBACK"},
}


def _spark_python_task(name: str, rel_path: str, params: list[str] | None = None):
    task_cfg = {
        "spark_python_task": {
            "python_file": f"{REPO_PATH}/{rel_path}",
            "parameters": params or [],
        }
    }
    if EXISTING_CLUSTER_ID:
        task_cfg["existing_cluster_id"] = EXISTING_CLUSTER_ID
    else:
        task_cfg["new_cluster"] = JOB_CLUSTER
    return task_cfg


default_args = {
    "owner": "data-eng",
    "retries": 2,                       # retry INFRA failures ...
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "depends_on_past": False,
}

with DAG(
    dag_id="ecommerce_batch_pipeline",
    description="Daily orders CDC + gold refresh for the e-commerce lakehouse",
    schedule="0 3 * * *",               # 03:00 daily
    start_date=datetime(2026, 7, 29),
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["ecommerce", "lakehouse", "cdc", "batch"],
) as dag:

    ingest = DatabricksSubmitRunOperator(
        task_id="bronze_orders_ingest",
        json=_spark_python_task("ingest", "src/bronze/batch_orders_ingest.py",
                                params=["{{ ds }}"]),
    )

    cdc = DatabricksSubmitRunOperator(
        task_id="silver_orders_cdc",
        json=_spark_python_task("cdc", "src/silver/silver_orders_cdc.py"),
    )

    dim_products = DatabricksSubmitRunOperator(
        task_id="silver_dim_products",
        json=_spark_python_task("dimp", "src/silver/dim_products.py"),
    )
    dim_users = DatabricksSubmitRunOperator(
        task_id="silver_dim_users",
        json=_spark_python_task("dimu", "src/silver/dim_users.py"),
    )

    gold_sales = DatabricksSubmitRunOperator(
        task_id="gold_daily_sales",
        json=_spark_python_task("gsales", "src/gold/gold_daily_sales.py"),
    )
    gold_perf = DatabricksSubmitRunOperator(
        task_id="gold_product_performance",
        json=_spark_python_task("gperf", "src/gold/gold_product_performance.py"),
    )

    # DQ gate runs LAST and is NOT retried (a data failure won't fix itself).
    dq_gate = DatabricksSubmitRunOperator(
        task_id="data_quality_gate",
        retries=0,
        json=_spark_python_task("dq", "src/dq/validation_rules.py"),
    )

    ingest >> cdc
    cdc >> [dim_products, dim_users]
    [cdc, dim_products] >> gold_sales
    [cdc, dim_products] >> gold_perf
    [gold_sales, gold_perf] >> dq_gate
