"""gold.shipment_funnel — daily shipment pickup-to-delivery conversion metrics.

Pure streaming-side gold, same shape as project 1's gold_session_funnel.py
and project 2's gold_quote_to_bind_funnel.py: rolls
silver.shipment_funnel_events into a daily funnel
(shipments -> picked up -> in transit -> delivered).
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
    spark = get_spark("gold-shipment-funnel")
    ensure_namespaces(spark, cfg)

    s = spark.read.table(cfg.table("silver_shipment_funnel"))
    tgt = cfg.table("gold_shipment_funnel")

    funnel = (
        s.withColumn("ship_date", F.to_date("ship_start"))
        .groupBy("ship_date")
        .agg(
            F.countDistinct("shipment_id").alias("shipments"),
            F.sum("did_pick_up").alias("shipments_picked_up"),
            F.sum("did_transit").alias("shipments_in_transit"),
            F.sum("did_deliver").alias("shipments_delivered"),
            F.avg("transit_seconds").alias("avg_transit_seconds"),
        )
        .withColumn("pickup_rate", F.when(F.col("shipments") > 0, F.col("shipments_picked_up") / F.col("shipments")).otherwise(F.lit(0.0)))
        .withColumn("transit_rate", F.when(F.col("shipments") > 0, F.col("shipments_in_transit") / F.col("shipments")).otherwise(F.lit(0.0)))
        .withColumn("delivery_rate", F.when(F.col("shipments") > 0, F.col("shipments_delivered") / F.col("shipments")).otherwise(F.lit(0.0)))
        .withColumn("_built_ts", F.current_timestamp())
    )
    funnel.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"gold.shipment_funnel built: {funnel.count()} days.")


if __name__ == "__main__":
    run()
