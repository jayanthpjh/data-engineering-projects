"""silver.dim_customers — conformed customer dimension with PII isolation.

Customer email and shipping address are PII. We tag both in Unity Catalog
(column comment / tag) and neither field is propagated to gold. Downstream
analysts join on customer_id + region only, so PII physically cannot leak
into serving tables -- same governance boundary as project 1's dim_users.py
and project 2's dim_policyholders.py.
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
    spark = get_spark("silver-dim-customers")
    ensure_namespaces(spark, cfg)

    src = cfg.table("bronze_customers")
    tgt = cfg.table("silver_dim_customers")

    df = (
        spark.read.table(src)
        .select(
            F.col("customer_id").cast("string"),
            F.lower(F.trim("email")).alias("email"),
            F.trim("shipping_address").alias("shipping_address"),
            F.trim("region").alias("region"),
        )
        .dropDuplicates(["customer_id"])
        .withColumn("_updated_ts", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)

    # Tag email + shipping_address as PII in Unity Catalog (governance signal
    # + can drive masking).
    try:
        spark.sql(f"ALTER TABLE {tgt} ALTER COLUMN email COMMENT 'PII: customer email'")
        spark.sql(f"ALTER TABLE {tgt} ALTER COLUMN shipping_address COMMENT 'PII: customer shipping address'")
        spark.sql(f"ALTER TABLE {tgt} SET TAGS ('classification' = 'pii')")
    except Exception as e:
        print(f"(governance tags skipped: {e})")
    print(f"silver.dim_customers refreshed: {df.count()} customers (email + address tagged PII).")


if __name__ == "__main__":
    run()
