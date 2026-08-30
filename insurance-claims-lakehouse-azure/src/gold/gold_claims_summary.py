"""gold.claims_summary — claim volume, avg reserve, and avg/total payout by
claim type and current status.

Pure batch/CDC-side gold: rolls silver.claims (current state) into a
liability-facing summary. This is the CDC pipeline's counterpart to
gold.daily_bind_summary -- claims track cost, quotes/binds track revenue.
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
    spark = get_spark("gold-claims-summary")
    ensure_namespaces(spark, cfg)

    claims = spark.read.table(cfg.table("silver_claims"))
    tgt = cfg.table("gold_claims_summary")

    summary = (
        claims.groupBy("claim_type", "status")
        .agg(
            F.count("*").alias("claims"),
            F.avg("reserve_amount").alias("avg_reserve"),
            F.avg("paid_amount").alias("avg_paid"),
            F.sum(F.coalesce(F.col("paid_amount"), F.lit(0.0))).alias("total_paid"),
        )
        .withColumn("_built_ts", F.current_timestamp())
    )
    summary.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"gold.claims_summary built: {summary.count()} (claim_type, status) rows.")


if __name__ == "__main__":
    run()
