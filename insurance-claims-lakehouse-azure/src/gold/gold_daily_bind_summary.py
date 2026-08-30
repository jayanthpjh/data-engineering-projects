"""gold.daily_bind_summary — premium written per day per product.

Source is silver.quote_funnel_events (the STREAMING pipeline), filtered to
quotes that actually bound -- see silver_quote_funnel.py's docstring for why
"premium written" is sourced from the quoting pipeline here rather than the
batch/CDC pipeline (which is how project 1's gold_daily_sales worked). Full
recompute (cheap at this grain); switch to an incremental MERGE if the fact
grows large.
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
    spark = get_spark("gold-daily-bind-summary")
    ensure_namespaces(spark, cfg)

    quotes = spark.read.table(cfg.table("silver_quote_funnel"))
    products = spark.read.table(cfg.table("silver_dim_products"))
    tgt = cfg.table("gold_daily_bind_summary")

    daily = (
        quotes.filter(F.col("did_bind") == 1)
        .join(products.select("product_code", "category"), "product_code", "left")
        .withColumn("bind_date", F.to_date("quote_end"))
        .groupBy("bind_date", "category")
        .agg(
            F.countDistinct("quote_id").alias("policies_bound"),
            F.sum("premium_estimate").alias("premium_written"),
        )
        .withColumn("_built_ts", F.current_timestamp())
    )
    daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"gold.daily_bind_summary built: {daily.count()} rows.")


if __name__ == "__main__":
    run()
