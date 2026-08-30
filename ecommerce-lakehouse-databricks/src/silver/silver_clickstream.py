"""Pipeline A (STREAMING) — silver.clickstream_sessions.

Reads bronze.clickstream_events (which carries `_rescued_data`), casts types
defensively, drops obvious junk, and sessionizes: aggregates events into one
row per session with counts, funnel flags, and duration. Runs as a streaming
job off the bronze Delta table (readStream on a Delta table = incremental).

Note we KEEP a pointer to rescued data volume so drift stays observable, but we
do not let rescued rows break the cast — bad values simply flow to the DQ layer.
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
    spark = get_spark("silver-clickstream")
    ensure_namespaces(spark, cfg)

    bronze = cfg.table("bronze_clickstream")
    target = cfg.table("silver_sessions")
    checkpoint = cfg.checkpoint_path("silver_sessions")

    events = (
        spark.readStream.table(bronze)
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .filter(F.col("session_id").isNotNull())
        .withColumn("_has_rescued", F.col("_rescued_data").isNotNull())
    )

    # Streaming aggregation with a watermark so state doesn't grow unbounded.
    sessions = (
        events.withWatermark("event_ts", "2 hours")
        .groupBy("session_id", F.window("event_ts", "30 minutes").alias("w"))
        .agg(
            F.min("event_ts").alias("session_start"),
            F.max("event_ts").alias("session_end"),
            F.count("*").alias("event_count"),
            F.approx_count_distinct("product_id").alias("products_viewed"),  # exact countDistinct unsupported on streaming aggregates
            F.max(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("did_add_to_cart"),
            F.max(F.when(F.col("event_type") == "checkout", 1).otherwise(0)).alias("did_checkout"),
            F.sum(F.col("_has_rescued").cast("int")).alias("rescued_event_count"),
            F.first("user_id", ignorenulls=True).alias("user_id"),
        )
        .withColumn("session_seconds",
                    F.col("session_end").cast("long") - F.col("session_start").cast("long"))
        .drop("w")
    )

    q = (
        sessions.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .outputMode("append")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .queryName("silver_clickstream_sessions")
        .toTable(target)
    )
    q.awaitTermination()
    print("silver.clickstream_sessions updated.")


if __name__ == "__main__":
    run()
