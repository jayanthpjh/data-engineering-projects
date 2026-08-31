"""silver.dim_carriers — conformed carrier dimension.

Batch-refreshed from bronze.carriers. No PII here (carriers are business
partners, not customers) -- contrast with dim_customers.py, which does need
PII isolation.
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
    spark = get_spark("silver-dim-carriers")
    ensure_namespaces(spark, cfg)

    src = cfg.table("bronze_carriers")
    tgt = cfg.table("silver_dim_carriers")

    df = (
        spark.read.table(src)
        .select(
            F.col("carrier_code").cast("string"),
            F.trim("name").alias("name"),
            F.trim("service_level").alias("service_level"),
        )
        .dropDuplicates(["carrier_code"])
        .withColumn("_updated_ts", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"silver.dim_carriers refreshed: {df.count()} carriers.")


if __name__ == "__main__":
    run()
