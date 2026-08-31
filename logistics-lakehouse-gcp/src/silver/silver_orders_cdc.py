"""Pipeline B (BATCH) — silver.orders via Change Data Capture (MERGE).

Same CDC algorithm as ecommerce-lakehouse-databricks's silver_orders_cdc.py
and insurance-claims-lakehouse-azure's silver_claims_cdc.py, applied to an
order's fulfillment lifecycle. bronze.order_changes is an append-only feed
of I/U/D events (an order moves CREATED -> PICKED -> PACKED -> SHIPPED ->
DELIVERED/RETURNED, or is cancelled). silver.orders must be the **current
state**: exactly one row per live order_id, updates applied, deletes
removed -- and it must be **idempotent** so a Cloud Composer retry never
double-applies a change.

Algorithm:
  1. Read only NEW change rows from bronze (by _ingest_ts watermark).
  2. Dedup to the LATEST change per order_id (row_number over _change_ts) so
     a batch containing several status changes for one order in one day
     (very common -- an order can move PICKED -> PACKED same day) resolves
     deterministically.
  3. MERGE into silver.orders on order_id:
        WHEN MATCHED AND op = 'D'    THEN DELETE   (cancelled order)
        WHEN MATCHED                 THEN UPDATE
        WHEN NOT MATCHED AND op<>'D' THEN INSERT
     (a delete for an order we've never seen is correctly a no-op.)

Why MERGE and not truncate+reload: applies only the delta, preserves history
implicitly (bronze keeps everything), and is safe to rerun.
"""
from __future__ import annotations
import sys, os

_this_file = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(_this_file)), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark, ensure_namespaces

SILVER_DDL = """
    order_id STRING, warehouse_id STRING, customer_id STRING, status STRING,
    item_count INT, order_value DECIMAL(18,2), order_placed_ts TIMESTAMP,
    _change_ts TIMESTAMP, _updated_ts TIMESTAMP
"""


def _high_watermark(spark, silver_fqn):
    """Latest bronze ingest already reflected in silver; None on first run."""
    from src.common.spark_utils import table_exists
    if not table_exists(spark, silver_fqn):
        return None
    row = spark.sql(f"SELECT max(_updated_ts) AS wm FROM {silver_fqn}").collect()[0]
    return row["wm"]


def run():
    from pyspark.sql import functions as F, Window
    from delta.tables import DeltaTable

    cfg = load_config()
    spark = get_spark("silver-orders-cdc")
    ensure_namespaces(spark, cfg)

    bronze = cfg.table("bronze_orders")
    silver = cfg.table("silver_orders")

    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver} ({SILVER_DDL}) USING DELTA")

    # 1) incremental read of new changes only
    wm = _high_watermark(spark, silver)
    changes = spark.read.table(bronze)
    if wm is not None:
        changes = changes.filter(F.col("_ingest_ts") > F.lit(wm))

    if changes.limit(1).count() == 0:
        print("No new order changes; silver.orders already current.")
        return

    # 2) collapse to latest change per order_id
    w = Window.partitionBy("order_id").orderBy(F.col("_change_ts").desc(), F.col("_ingest_ts").desc())
    latest = (
        changes.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            "order_id", "op", "_change_ts", "warehouse_id", "customer_id",
            "status", "item_count", "order_value", "order_placed_ts",
        )
        .withColumn("_updated_ts", F.col("_change_ts"))
    )

    # 3) CDC MERGE
    tgt = DeltaTable.forName(spark, silver)
    (
        tgt.alias("t")
        .merge(latest.alias("s"), "t.order_id = s.order_id")
        .whenMatchedDelete(condition="s.op = 'D'")
        .whenMatchedUpdate(set={
            "warehouse_id": "s.warehouse_id", "customer_id": "s.customer_id",
            "status": "s.status", "item_count": "s.item_count",
            "order_value": "s.order_value", "order_placed_ts": "s.order_placed_ts",
            "_change_ts": "s._change_ts", "_updated_ts": "s._updated_ts",
        })
        .whenNotMatchedInsert(condition="s.op <> 'D'", values={
            "order_id": "s.order_id", "warehouse_id": "s.warehouse_id",
            "customer_id": "s.customer_id", "status": "s.status",
            "item_count": "s.item_count", "order_value": "s.order_value",
            "order_placed_ts": "s.order_placed_ts", "_change_ts": "s._change_ts",
            "_updated_ts": "s._updated_ts",
        })
        .execute()
    )
    n = spark.read.table(silver).count()
    print(f"CDC MERGE applied. silver.orders now holds {n} current orders.")


if __name__ == "__main__":
    run()
