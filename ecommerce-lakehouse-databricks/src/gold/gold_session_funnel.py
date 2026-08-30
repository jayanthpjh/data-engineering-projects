"""gold.session_funnel — session-level conversion metrics from clickstream.

Pure streaming-side gold: rolls silver.clickstream_sessions into a daily
funnel (sessions -> sessions with cart -> sessions with checkout).
"""
from __future__ import annotations
import sys, os
sys.path.append(os.path.join(os.path.dirname(__file__), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark, ensure_namespaces


def run():
    from pyspark.sql import functions as F
    cfg = load_config()
    spark = get_spark("gold-session-funnel")
    ensure_namespaces(spark, cfg)

    s = spark.read.table(cfg.table("silver_sessions"))
    tgt = cfg.table("gold_session_funnel")

    funnel = (
        s.withColumn("session_date", F.to_date("session_start"))
        .groupBy("session_date")
        .agg(
            F.countDistinct("session_id").alias("sessions"),
            F.sum("did_add_to_cart").alias("sessions_with_cart"),
            F.sum("did_checkout").alias("sessions_with_checkout"),
            F.avg("session_seconds").alias("avg_session_seconds"),
        )
        .withColumn("cart_conversion", F.when(F.col("sessions") > 0, F.col("sessions_with_cart") / F.col("sessions")).otherwise(F.lit(0.0)))
        .withColumn("checkout_conversion", F.when(F.col("sessions") > 0, F.col("sessions_with_checkout") / F.col("sessions")).otherwise(F.lit(0.0)))
        .withColumn("_built_ts", F.current_timestamp())
    )
    funnel.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"gold.session_funnel built: {funnel.count()} days.")


if __name__ == "__main__":
    run()
