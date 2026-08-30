"""Pipeline B (BATCH) — bronze orders change-feed ingest.

Bronze here is deliberately dumb: it appends the raw daily change feed exactly
as it arrived (op = I/U/D, _change_ts, business columns). No dedup, no merge —
that all happens in silver (src/silver/silver_orders_cdc.py). Keeping bronze
append-only gives a full audit trail and lets silver be rebuilt/replayed from
it if a downstream run goes wrong.

Two ways in:
  * COPY INTO (idempotent, tracks loaded files) — preferred on Databricks.
  * spark.read fallback — for local runs against data/sample.

Run as an Airflow-triggered Databricks job task (see airflow/dags).
"""
from __future__ import annotations
import sys, os

_this_file = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(_this_file)), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark, ensure_namespaces, table_exists

# Declared schema for the change feed. op/_change_ts are the CDC control cols.
ORDERS_DDL = """
    order_id STRING, op STRING, _change_ts TIMESTAMP,
    user_id STRING, product_id STRING, quantity INT,
    amount DECIMAL(18,2), status STRING, order_ts TIMESTAMP
"""

# Explicit (name, type) list for the COPY INTO SELECT — deliberately NOT
# derived by splitting ORDERS_DDL on commas: DECIMAL(18,2) contains a comma
# itself, so a naive split mangles the column list (this broke COPY INTO in
# testing -- "amount, 2)" showed up as a bogus column -- see docs/runbook.md
# INC-5).
#
# Each column is also explicitly CAST to its target type in the SELECT below.
# Why: COPY INTO's own CSV reader (FORMAT_OPTIONS 'inferSchema'='false')
# infers every column as STRING -- it does NOT pick up bronze_orders'
# declared TIMESTAMP/INT/DECIMAL types the way the spark.read fallback does
# via .schema(ORDERS_DDL). Without an explicit CAST, Delta's schema-merge
# check compares the incoming STRING columns against the existing typed
# target columns and refuses to reconcile them (DELTA_MERGE_INCOMPATIBLE_DATATYPE:
# "Failed to merge incompatible data types TimestampType and StringType" on
# _change_ts -- see docs/runbook.md INC-6). Casting in the SELECT makes the
# source projection's schema match the target exactly, so there is nothing
# left to merge.
ORDERS_COLUMNS = [
    ("order_id", "STRING"),
    ("op", "STRING"),
    ("_change_ts", "TIMESTAMP"),
    ("user_id", "STRING"),
    ("product_id", "STRING"),
    ("quantity", "INT"),
    ("amount", "DECIMAL(18,2)"),
    ("status", "STRING"),
    ("order_ts", "TIMESTAMP"),
]


def ingest(load_date: str | None = None):
    from pyspark.sql import functions as F

    cfg = load_config()
    spark = get_spark("bronze-orders-ingest")
    ensure_namespaces(spark, cfg)

    target = cfg.table("bronze_orders")
    source_dir = cfg.raw_path("orders")

    # Ensure the append-only bronze table exists with control columns.
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {target} ("
        f"{ORDERS_DDL}, _ingest_ts TIMESTAMP, _source_file STRING) USING DELTA"
    )

    # Prefer COPY INTO: idempotent, remembers which files it already loaded, so
    # rerunning the same day is a no-op instead of a double-load.
    try:
        spark.sql(
            f"""
            COPY INTO {target}
            FROM (
              SELECT {', '.join(f'CAST({name} AS {typ}) AS {name}' for name, typ in ORDERS_COLUMNS)},
                     current_timestamp() AS _ingest_ts,
                     _metadata.file_path AS _source_file
              FROM '{source_dir}'
            )
            FILEFORMAT = CSV
            FORMAT_OPTIONS ('header'='true', 'inferSchema'='false')
            COPY_OPTIONS ('mergeSchema'='false')
            """
        )
        print(f"COPY INTO complete -> {target}")
        return
    except Exception as e:
        print(f"COPY INTO unavailable ({e}); falling back to spark.read append.")

    df = (
        spark.read.option("header", "true").schema(ORDERS_DDL).csv(source_dir)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
    df.write.format("delta").mode("append").saveAsTable(target)
    print(f"Appended {df.count()} change rows -> {target}")


if __name__ == "__main__":
    ingest(load_date=(sys.argv[1] if len(sys.argv) > 1 else None))
