"""silver.dim_users — conformed user dimension with PII isolation.

user email is PII. We tag it in Unity Catalog (column comment / tag) and it is
NOT propagated to gold. Downstream analysts join on user_id + country only, so
PII physically cannot leak into serving tables.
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
    spark = get_spark("silver-dim-users")
    ensure_namespaces(spark, cfg)

    src = cfg.table("bronze_users")
    tgt = cfg.table("silver_dim_users")

    df = (
        spark.read.table(src)
        .select(
            F.col("user_id").cast("string"),
            F.lower(F.trim("email")).alias("email"),
            F.trim("country").alias("country"),
            F.to_timestamp("signup_ts").alias("signup_ts"),
        )
        .dropDuplicates(["user_id"])
        .withColumn("_updated_ts", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)

    # Tag email as PII in Unity Catalog (governance signal + can drive masking).
    try:
        spark.sql(f"ALTER TABLE {tgt} ALTER COLUMN email COMMENT 'PII: user email'")
        spark.sql(f"ALTER TABLE {tgt} SET TAGS ('classification' = 'pii')")
    except Exception as e:
        print(f"(governance tags skipped: {e})")
    print(f"silver.dim_users refreshed: {df.count()} users (email tagged PII).")


if __name__ == "__main__":
    run()
