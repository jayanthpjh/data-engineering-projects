"""Pipeline A (STREAMING) — silver.shipment_funnel_events.

Reads bronze.shipment_events (which carries `_rescued_data`), casts types
defensively, and rolls events into one row per shipment with funnel flags
and the peak in-transit temperature. Runs as a streaming job off the bronze
Delta table (readStream on a Delta table = incremental), same pattern as
ecommerce-lakehouse-databricks's silver_clickstream.py and
insurance-claims-lakehouse-azure's silver_quote_funnel.py.

Design note (why this table, not silver.orders, feeds gold's "on-time
delivery" number): a delivery's timing is a scan-event fact -- the carrier's
own tracking system is the source of truth for when a package actually
arrived, not the order-management system's internal status field. So this
project's "headline operational metric" comes from the **streaming**
pipeline, same asymmetry as project 2's premium-written number (quoting
flow, not the claims/CDC side) and the reverse of project 1 (where the
batch/CDC orders table fed the revenue number).

`peak_temperature_c` uses F.max() deliberately, not "latest known" --
for a cold-chain shipment, the number that actually matters for compliance
is the highest temperature reached anywhere in the journey, not just the
most recent reading.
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
    spark = get_spark("silver-shipment-funnel")
    ensure_namespaces(spark, cfg)

    bronze = cfg.table("bronze_shipments")
    target = cfg.table("silver_shipment_funnel")
    checkpoint = cfg.checkpoint_path("silver_shipment_funnel")

    events = (
        spark.readStream.table(bronze)
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .filter(F.col("shipment_id").isNotNull())
        .withColumn("_has_rescued", F.col("_rescued_data").isNotNull())
    )

    # Streaming aggregation with a watermark so state doesn't grow unbounded.
    funnel = (
        events.withWatermark("event_ts", "2 hours")
        .groupBy("shipment_id", F.window("event_ts", "30 minutes").alias("w"))
        .agg(
            F.min("event_ts").alias("ship_start"),
            F.max("event_ts").alias("ship_end"),
            F.count("*").alias("event_count"),
            F.max(F.when(F.col("event_type") == "picked_up", 1).otherwise(0)).alias("did_pick_up"),
            F.max(F.when(F.col("event_type") == "in_transit", 1).otherwise(0)).alias("did_transit"),
            F.max(F.when(F.col("event_type") == "delivered", 1).otherwise(0)).alias("did_deliver"),
            # exact countDistinct/first-non-null need care on streaming aggregates;
            # first(..., ignorenulls=True) is fine here (not a distinct-count op) --
            # ecommerce-lakehouse-databricks's INC-8 was specifically about
            # countDistinct, not first().
            F.first("vehicle_id", ignorenulls=True).alias("vehicle_id"),
            F.first("carrier_code", ignorenulls=True).alias("carrier_code"),
            F.max("temperature_c").alias("peak_temperature_c"),
            F.sum(F.col("_has_rescued").cast("int")).alias("rescued_event_count"),
        )
        .withColumn("transit_seconds",
                    F.col("ship_end").cast("long") - F.col("ship_start").cast("long"))
        .drop("w")
    )

    q = (
        funnel.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .outputMode("append")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .queryName("silver_shipment_funnel_events")
        .toTable(target)
    )
    q.awaitTermination()
    print("silver.shipment_funnel_events updated.")


if __name__ == "__main__":
    run()
