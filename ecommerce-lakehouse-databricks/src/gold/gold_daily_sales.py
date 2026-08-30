"""gold.daily_sales — revenue and units per day per category.

Joins current-state silver.orders (CDC output) to dim_products for category.
Only counts non-cancelled orders. Full recompute (cheap at this grain);
switch to an incremental MERGE if the fact grows large.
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
    spark = get_spark("gold-daily-sales")
    ensure_namespaces(spark, cfg)

    orders = spark.read.table(cfg.table("silver_orders"))
    products = spark.read.table(cfg.table("silver_dim_products"))
    tgt = cfg.table("gold_daily_sales")

    daily = (
        orders.filter(F.col("status") != "CANCELLED")
        .join(products.select("product_id", "category"), "product_id", "left")
        .withColumn("order_date", F.to_date("order_ts"))
        .groupBy("order_date", "category")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("amount").alias("revenue"),
        )
        .withColumn("_built_ts", F.current_timestamp())
    )
    daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"gold.daily_sales built: {daily.count()} rows.")


if __name__ == "__main__":
    run()
