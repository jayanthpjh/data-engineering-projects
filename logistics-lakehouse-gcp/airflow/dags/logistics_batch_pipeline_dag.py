"""Cloud Composer / Airflow DAG -- daily BATCH pipeline for the logistics
lakehouse.

Orchestrates ONLY the batch + CDC side (the shipment-tracking stream runs
continuously as a supervised Databricks job, not on a schedule -- putting a
long-running stream inside a daily DAG is the same anti-pattern here as it
was for project 1's clickstream stream and project 2's quote stream).

Flow:
    [bronze_orders_ingest, bronze_reference_ingest]
      -> silver_orders_cdc, [dim_warehouses, dim_carriers, dim_customers]
      -> gold_order_fulfillment_summary, gold_daily_delivery_summary, gold_shipment_funnel
      -> data_quality_gate

Note `bronze_reference_ingest` is wired as a REAL task dependency for the
three dim tasks from day one -- ecommerce-lakehouse-databricks's Track B DAG
did not do this (that project's Airflow path was written up but never
actually run, so the gap was never caught) and its Track A Asset Bundle
learned the lesson the hard way as INC-8. Applied correctly here from the
start, since this project's Airflow DAG is the one actually meant to run.

Every task runs through a single generic `notebook_task` (the workspace
notebook `notebooks/run_task.py`), parameterized per task via
`base_parameters` -- NOT `spark_python_task` pointing directly at the
`src/**/*.py` files, despite that being the more obvious approach. Real
incident (see docs/runbook.md INC-1): this Databricks-on-GCP workspace tier's
default serverless network policy blocks `spark_python_task` job runs from
reaching external GCS via the raw Hadoop connector's metadata-server
credential path, but allows the same code running as a `notebook_task`. The
underlying pipeline code in src/bronze, src/silver, src/gold, src/dq is
unchanged; only how each task invokes it differs. (INC-1's actual root fix
was moving streaming checkpoints onto a Unity Catalog Volume, not the
notebook_task switch alone -- but notebook_task is kept anyway per the
runbook's note on why, and it's what every task here uses uniformly.)

Real incident (INC-3, see docs/runbook.md): DatabricksSubmitRunOperator's
default payload shape -- a bare top-level `notebook_task` with no cluster
spec -- is the Jobs API's SINGLE-TASK submit format, which requires one of
job_cluster_key/new_cluster/existing_cluster_id. Serverless compute has none
of those, so every task failed with `INVALID_PARAMETER_VALUE: One of
job_cluster_key, new_cluster, or existing_cluster_id must be specified. For
serverless compute, please use multi-task with tasks array instead.` Fixed
by wrapping each task's payload in a `tasks: [...]` array (one task per
array, since each Airflow task still submits its own separate Databricks job
run) -- the same multi-task shape already proven working in the manual CLI
validation runs (day1_batch_job.json etc, see docs/runbook.md).

Requires: apache-airflow-providers-databricks, an Airflow connection
`databricks_default` (host + token, backed by Secret Manager on Cloud
Composer -- see PLAYBOOK.md), and the src/ files + notebooks/run_task.py
deployed to the workspace at NOTEBOOK_PATH's parent (see PLAYBOOK.md B7 --
deployed via `databricks sync` + `databricks workspace import`, not
Databricks Repos, since this project pushes to GitHub only after live
validation, per the same discipline as every other project in this repo).
"""
from __future__ import annotations
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

# --- deployment-specific settings (override via Airflow Variables/UI) ---
NOTEBOOK_PATH = Variable.get(
    "logistics_databricks_notebook_path",
    default_var="/Workspace/Shared/logistics-lakehouse-gcp/notebooks/run_task",
)
EXISTING_CLUSTER_ID = Variable.get("logistics_databricks_cluster_id", default_var=None)

# No new_cluster fallback: this workspace tier only supports serverless
# compute (a plain job-cluster submission is rejected outright with
# "Error: Only serverless compute is supported in the workspace"), and
# serverless is also what INC-1's fix depends on -- so when
# EXISTING_CLUSTER_ID isn't set, the task spec omits a compute block
# entirely. It must still be submitted in multi-task ("tasks": [...]) shape
# though -- see INC-3 above -- or the Jobs API rejects it outright even
# though it resolves to serverless fine once wrapped correctly.


def _notebook_task(task_key: str, module: str, func: str = "run", load_date_template: str | None = None):
    base_parameters = {"module": module, "func": func}
    if load_date_template:
        base_parameters["load_date"] = load_date_template
    task_spec = {
        "task_key": task_key,
        "notebook_task": {
            "notebook_path": NOTEBOOK_PATH,
            "base_parameters": base_parameters,
        },
    }
    if EXISTING_CLUSTER_ID:
        task_spec["existing_cluster_id"] = EXISTING_CLUSTER_ID
    return {"tasks": [task_spec]}


default_args = {
    "owner": "data-eng",
    "retries": 2,                       # retry INFRA failures ...
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "depends_on_past": False,
}

with DAG(
    dag_id="logistics_batch_pipeline",
    description="Daily order-fulfillment CDC + gold refresh for the logistics lakehouse",
    schedule="0 3 * * *",               # 03:00 daily
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
    tags=["logistics", "lakehouse", "cdc", "batch", "gcp"],
) as dag:

    orders_ingest = DatabricksSubmitRunOperator(
        task_id="bronze_orders_ingest",
        json=_notebook_task("bronze_orders_ingest", "src.bronze.batch_orders_ingest", "ingest", load_date_template="{{ ds }}"),
    )
    reference_ingest = DatabricksSubmitRunOperator(
        task_id="bronze_reference_ingest",
        json=_notebook_task("bronze_reference_ingest", "src.bronze.batch_reference_ingest", "ingest"),
    )

    cdc = DatabricksSubmitRunOperator(
        task_id="silver_orders_cdc",
        json=_notebook_task("silver_orders_cdc", "src.silver.silver_orders_cdc", "run"),
    )

    dim_warehouses = DatabricksSubmitRunOperator(
        task_id="silver_dim_warehouses",
        json=_notebook_task("silver_dim_warehouses", "src.silver.dim_warehouses", "run"),
    )
    dim_carriers = DatabricksSubmitRunOperator(
        task_id="silver_dim_carriers",
        json=_notebook_task("silver_dim_carriers", "src.silver.dim_carriers", "run"),
    )
    dim_customers = DatabricksSubmitRunOperator(
        task_id="silver_dim_customers",
        json=_notebook_task("silver_dim_customers", "src.silver.dim_customers", "run"),
    )

    gold_fulfillment = DatabricksSubmitRunOperator(
        task_id="gold_order_fulfillment_summary",
        json=_notebook_task("gold_order_fulfillment_summary", "src.gold.gold_order_fulfillment_summary", "run"),
    )
    # These two read silver.shipment_funnel_events, which the separately
    # supervised streaming job maintains -- this DAG doesn't produce that
    # table, it just triggers a rebuild off whatever the stream has already
    # landed, same pattern as project 1's gold_product_performance reading
    # clickstream sessions it didn't itself generate.
    gold_delivery = DatabricksSubmitRunOperator(
        task_id="gold_daily_delivery_summary",
        json=_notebook_task("gold_daily_delivery_summary", "src.gold.gold_daily_delivery_summary", "run"),
    )
    gold_funnel = DatabricksSubmitRunOperator(
        task_id="gold_shipment_funnel",
        json=_notebook_task("gold_shipment_funnel", "src.gold.gold_shipment_funnel", "run"),
    )

    # DQ gate runs LAST and is NOT retried (a data failure won't fix itself).
    dq_gate = DatabricksSubmitRunOperator(
        task_id="data_quality_gate",
        retries=0,
        json=_notebook_task("data_quality_gate", "src.dq.validation_rules", "enforce"),
    )

    orders_ingest >> cdc
    reference_ingest >> [dim_warehouses, dim_carriers, dim_customers]
    [cdc, dim_warehouses] >> gold_fulfillment
    dim_carriers >> gold_delivery
    # gold_funnel has no batch-side dependency -- it reads the stream-produced
    # silver.shipment_funnel_events table directly, and is scheduled here
    # only so its run lands roughly in step with the rest of the daily batch.
    [gold_fulfillment, gold_delivery, gold_funnel, dim_customers] >> dq_gate
