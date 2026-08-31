"""gold.order_fulfillment_summary — order volume, avg order value by
warehouse region and current status.

Pure batch/CDC-side gold: rolls silver.orders (current state) into an
operations-facing summary. This is the CDC pipeline's counterpart to
gold.daily_delivery_summary -- orders track fulfillment throughput,
shipments/deliveries track the customer-facing timing promise.
"""
from __future__ import annotations
import sys, os
_this_file = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(_this_file)), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark, ensure_namespaces


def run():
    from pyspark.sql import functions as F
    cfg = load_config()
    spark = get_spark("gold-order-fulfillment-summary")
    ensure_namespaces(spark, cfg)

    orders = spark.read.table(cfg.table("silver_orders"))
    warehouses = spark.read.table(cfg.table("silver_dim_warehouses"))
    tgt = cfg.table("gold_order_fulfillment_summary")

    summary = (
        orders.join(warehouses.select("warehouse_id", "region"), "warehouse_id", "left")
        .groupBy("region", "status")
        .agg(
            F.count("*").alias("orders"),
            F.avg("order_value").alias("avg_order_value"),
            F.sum(F.coalesce(F.col("order_value"), F.lit(0.0))).alias("total_order_value"),
        )
        .withColumn("_built_ts", F.current_timestamp())
    )
    summary.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"gold.order_fulfillment_summary built: {summary.count()} (region, status) rows.")


if __name__ == "__main__":
    run()
