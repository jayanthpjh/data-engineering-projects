# Databricks notebook source
# MAGIC %md
# MAGIC ## run_task -- generic task-runner notebook
# MAGIC
# MAGIC Real incident (project 3, GCP Track B): this Databricks-on-GCP workspace's
# MAGIC default serverless network policy blocks GCS access from `spark_python_task`
# MAGIC job runs (403 "Access to storage destination is denied because of serverless
# MAGIC network policy"), but allows it from `notebook_task` job runs and SQL
# MAGIC warehouses. Editing/creating network policies is gated behind an
# MAGIC Enterprise/Dedicated pricing tier this account doesn't have, so instead of
# MAGIC changing the policy, every pipeline task now runs through this one
# MAGIC parameterized notebook via `notebook_task` rather than pointing
# MAGIC `spark_python_task` directly at the `src/**/*.py` files. The underlying
# MAGIC pipeline code (src/bronze, src/silver, src/gold, src/dq) is unchanged --
# MAGIC this just changes how each script's entry-point function gets invoked.

# COMMAND ----------

dbutils.widgets.text("module", "")     # dotted path, e.g. src.bronze.batch_orders_ingest
dbutils.widgets.text("func", "run")    # entry-point function name, e.g. run / build_stream / ingest / enforce
dbutils.widgets.text("load_date", "")  # optional -- only bronze_orders_ingest uses this

# COMMAND ----------

import sys
import importlib

sys.path.append("/Workspace/Shared/logistics-lakehouse-gcp")

module_name = dbutils.widgets.get("module")
func_name = dbutils.widgets.get("func")
load_date = dbutils.widgets.get("load_date")

if not module_name:
    raise ValueError("Widget 'module' is required, e.g. src.bronze.batch_orders_ingest")

mod = importlib.import_module(module_name)
fn = getattr(mod, func_name)

if load_date:
    result = fn(load_date=load_date)
else:
    result = fn()

# build_stream() returns a StreamingQuery -- the streaming tasks need this
# awaited so the job run doesn't terminate the query mid-flight (availableNow
# still needs awaitTermination() to actually block until the batch finishes).
if result is not None and hasattr(result, "awaitTermination"):
    result.awaitTermination()

print(f"Completed {module_name}.{func_name}()" + (f" load_date={load_date}" if load_date else ""))
