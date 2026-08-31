"""silver.dim_warehouses — conformed warehouse dimension.

Batch-refreshed from bronze.warehouses. Small, slowly-changing; kept simple
(overwrite current snapshot) but structured so SCD-2 history could be added
if warehouse metadata needed to be tracked over time. Used by gold to attach
region to orders and deliveries.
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
    spark = get_spark("silver-dim-warehouses")
    ensure_namespaces(spark, cfg)

    src = cfg.table("bronze_warehouses")
    tgt = cfg.table("silver_dim_warehouses")

    df = (
        spark.read.table(src)
        .select(
            F.col("warehouse_id").cast("string"),
            F.trim("name").alias("name"),
            F.trim("region").alias("region"),
        )
        .dropDuplicates(["warehouse_id"])
        .withColumn("_updated_ts", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"silver.dim_warehouses refreshed: {df.count()} warehouses.")


if __name__ == "__main__":
    run()
