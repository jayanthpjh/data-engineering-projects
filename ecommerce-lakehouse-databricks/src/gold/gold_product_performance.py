"""gold.product_performance — the view->cart->purchase funnel per product.

Combines the STREAMING side (clickstream product views + add-to-carts) with
the BATCH/CDC side (actual orders). This is where the two pipelines meet: it
only makes sense because clickstream is fresh (streaming) and orders are
correct current-state (CDC).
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
    spark = get_spark("gold-product-performance")
    ensure_namespaces(spark, cfg)

    # clickstream events live in bronze; read as batch snapshot for the funnel
    clicks = spark.read.table(cfg.table("bronze_clickstream"))
    orders = spark.read.table(cfg.table("silver_orders"))
    products = spark.read.table(cfg.table("silver_dim_products"))
    tgt = cfg.table("gold_product_performance")

    views = (
        clicks.filter(F.col("event_type") == "product_view")
        .groupBy("product_id").agg(F.count("*").alias("views"))
    )
    carts = (
        clicks.filter(F.col("event_type") == "add_to_cart")
        .groupBy("product_id").agg(F.count("*").alias("add_to_carts"))
    )
    purchases = (
        orders.filter(F.col("status") != "CANCELLED")
        .groupBy("product_id")
        .agg(F.countDistinct("order_id").alias("purchases"), F.sum("amount").alias("revenue"))
    )

    perf = (
        products.select("product_id", "name", "category")
        .join(views, "product_id", "left")
        .join(carts, "product_id", "left")
        .join(purchases, "product_id", "left")
        .na.fill(0, ["views", "add_to_carts", "purchases"])
        .withColumn("cart_rate", F.when(F.col("views") > 0, F.col("add_to_carts") / F.col("views")).otherwise(F.lit(0.0)))
        .withColumn("purchase_rate", F.when(F.col("add_to_carts") > 0, F.col("purchases") / F.col("add_to_carts")).otherwise(F.lit(0.0)))
        .withColumn("_built_ts", F.current_timestamp())
    )
    perf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)
    print(f"gold.product_performance built: {perf.count()} products.")


if __name__ == "__main__":
    run()
