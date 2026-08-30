"""silver.dim_products — conformed insurance product dimension.

Batch-refreshed from bronze.products. Small, slowly-changing; here we keep it
simple (overwrite current snapshot) but structure it so an SCD-2 history
could be added if product pricing needed to be tracked over time. Used by
gold to attach category + base premium to claims and quote funnel rows.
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
    spark = get_spark("silver-dim-products")
    ensure_namespaces(spark, cfg)

    src = cfg.table("bronze_products")
    tgt = cfg.table("silver_dim_products")

    df = (
        spark.read.table(src)
        .select(
            F.col("product_code").cast("string"),
            F.trim("name").alias("name"),
            F.trim("category").alias("category"),
            F.col("base_premium").cast("decimal(18,2)"),
        )
        .dropDuplicates(["product_code"])
        .withColumn("_updated_ts", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"silver.dim_products refreshed: {df.count()} products.")


if __name__ == "__main__":
    run()
