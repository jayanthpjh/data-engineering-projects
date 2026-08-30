"""silver.dim_agents — conformed agent/agency dimension.

Batch-refreshed from bronze.agents. No PII here (agents are business
contacts, not policyholders) -- contrast with dim_policyholders.py, which
does need PII isolation.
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
    spark = get_spark("silver-dim-agents")
    ensure_namespaces(spark, cfg)

    src = cfg.table("bronze_agents")
    tgt = cfg.table("silver_dim_agents")

    df = (
        spark.read.table(src)
        .select(
            F.col("agent_id").cast("string"),
            F.trim("name").alias("name"),
            F.trim("agency").alias("agency"),
            F.trim("region").alias("region"),
        )
        .dropDuplicates(["agent_id"])
        .withColumn("_updated_ts", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"silver.dim_agents refreshed: {df.count()} agents.")


if __name__ == "__main__":
    run()
