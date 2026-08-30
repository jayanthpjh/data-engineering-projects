"""gold.quote_to_bind_funnel — daily quote-to-bind conversion metrics.

Pure streaming-side gold, same shape as project 1's gold_session_funnel.py:
rolls silver.quote_funnel_events into a daily funnel
(quotes -> coverage selected -> submitted -> bound).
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
    spark = get_spark("gold-quote-to-bind-funnel")
    ensure_namespaces(spark, cfg)

    q = spark.read.table(cfg.table("silver_quote_funnel"))
    tgt = cfg.table("gold_quote_to_bind_funnel")

    funnel = (
        q.withColumn("quote_date", F.to_date("quote_start"))
        .groupBy("quote_date")
        .agg(
            F.countDistinct("quote_id").alias("quotes"),
            F.sum("did_select_coverage").alias("quotes_with_coverage"),
            F.sum("did_submit_application").alias("quotes_submitted"),
            F.sum("did_bind").alias("quotes_bound"),
            F.avg("quote_seconds").alias("avg_quote_seconds"),
        )
        .withColumn("coverage_conversion", F.when(F.col("quotes") > 0, F.col("quotes_with_coverage") / F.col("quotes")).otherwise(F.lit(0.0)))
        .withColumn("submit_conversion", F.when(F.col("quotes") > 0, F.col("quotes_submitted") / F.col("quotes")).otherwise(F.lit(0.0)))
        .withColumn("bind_conversion", F.when(F.col("quotes") > 0, F.col("quotes_bound") / F.col("quotes")).otherwise(F.lit(0.0)))
        .withColumn("_built_ts", F.current_timestamp())
    )
    funnel.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"gold.quote_to_bind_funnel built: {funnel.count()} days.")


if __name__ == "__main__":
    run()
