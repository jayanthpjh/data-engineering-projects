"""gold.daily_delivery_summary — deliveries + avg transit time per day per carrier.

Source is silver.shipment_funnel_events (the STREAMING pipeline), filtered
to shipments that actually delivered -- see silver_shipment_funnel.py's
docstring for why "delivery timing" is sourced from the tracking pipeline
here rather than the batch/CDC pipeline (which is how project 1's
gold_daily_sales worked). Full recompute (cheap at this grain); switch to an
incremental MERGE if the fact grows large.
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
    spark = get_spark("gold-daily-delivery-summary")
    ensure_namespaces(spark, cfg)

    shipments = spark.read.table(cfg.table("silver_shipment_funnel"))
    carriers = spark.read.table(cfg.table("silver_dim_carriers"))
    tgt = cfg.table("gold_daily_delivery_summary")

    daily = (
        shipments.filter(F.col("did_deliver") == 1)
        .join(carriers.select("carrier_code", "name", "service_level"), "carrier_code", "left")
        .withColumn("delivery_date", F.to_date("ship_end"))
        .groupBy("delivery_date", "name", "service_level")
        .agg(
            F.countDistinct("shipment_id").alias("deliveries"),
            F.avg(F.col("transit_seconds") / 3600.0).alias("avg_transit_hours"),
            F.avg("peak_temperature_c").alias("avg_peak_temperature_c"),
        )
        .withColumn("_built_ts", F.current_timestamp())
    )
    daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"gold.daily_delivery_summary built: {daily.count()} rows.")


if __name__ == "__main__":
    run()
