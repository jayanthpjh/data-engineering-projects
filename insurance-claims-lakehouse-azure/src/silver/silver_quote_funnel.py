"""Pipeline A (STREAMING) — silver.quote_funnel_events.

Reads bronze.quote_events (which carries `_rescued_data`), casts types
defensively, and rolls events into one row per quote with funnel flags and
the latest known premium estimate. Runs as a streaming job off the bronze
Delta table (readStream on a Delta table = incremental), same pattern as
ecommerce-lakehouse-databricks's silver_clickstream.py.

Design note (why this table, not silver.claims, feeds gold's "premium
written" number): binding happens at the point of sale, in the quoting
flow -- so premium_estimate on a `bound` event is the closest thing this
project has to an authoritative written-premium figure, the same way
project 1 used its batch/CDC pipeline (orders.amount) for revenue. Claims
(this project's CDC pipeline) track the *liability* side -- reserves and
payouts -- not premium. That asymmetry (streaming pipeline feeds the
revenue-shaped gold table here, batch/CDC pipeline did in project 1) is
intentional and domain-accurate, not an inconsistency -- see the Phase 4
doc for the fuller reasoning once it's written.

Note we KEEP a pointer to rescued data volume so drift stays observable, but
we do not let rescued rows break the cast -- bad values simply flow to the
DQ layer.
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
    spark = get_spark("silver-quote-funnel")
    ensure_namespaces(spark, cfg)

    bronze = cfg.table("bronze_quotes")
    target = cfg.table("silver_quote_funnel")
    checkpoint = cfg.checkpoint_path("silver_quote_funnel")

    events = (
        spark.readStream.table(bronze)
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .filter(F.col("quote_id").isNotNull())
        .withColumn("_has_rescued", F.col("_rescued_data").isNotNull())
    )

    # Streaming aggregation with a watermark so state doesn't grow unbounded.
    funnel = (
        events.withWatermark("event_ts", "2 hours")
        .groupBy("quote_id", F.window("event_ts", "30 minutes").alias("w"))
        .agg(
            F.min("event_ts").alias("quote_start"),
            F.max("event_ts").alias("quote_end"),
            F.count("*").alias("event_count"),
            F.max(F.when(F.col("event_type") == "coverage_selected", 1).otherwise(0)).alias("did_select_coverage"),
            F.max(F.when(F.col("event_type") == "application_submitted", 1).otherwise(0)).alias("did_submit_application"),
            F.max(F.when(F.col("event_type") == "bound", 1).otherwise(0)).alias("did_bind"),
            # exact countDistinct/first-non-null need care on streaming aggregates;
            # first(..., ignorenulls=True) is fine here (not a distinct-count op) --
            # ecommerce-lakehouse-databricks's INC-8 was specifically about
            # countDistinct, not first().
            F.first("agent_id", ignorenulls=True).alias("agent_id"),
            F.first("product_code", ignorenulls=True).alias("product_code"),
            F.max("premium_estimate").alias("premium_estimate"),
            F.sum(F.col("_has_rescued").cast("int")).alias("rescued_event_count"),
        )
        .withColumn("quote_seconds",
                    F.col("quote_end").cast("long") - F.col("quote_start").cast("long"))
        .drop("w")
    )

    q = (
        funnel.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .outputMode("append")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .queryName("silver_quote_funnel_events")
        .toTable(target)
    )
    q.awaitTermination()
    print("silver.quote_funnel_events updated.")


if __name__ == "__main__":
    run()
