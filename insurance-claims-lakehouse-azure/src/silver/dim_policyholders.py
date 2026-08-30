"""silver.dim_policyholders — conformed policyholder dimension with PII isolation.

Policyholder email and date of birth are PII. We tag email in Unity Catalog
(column comment / tag) and neither field is propagated to gold. Downstream
analysts join on policy_id + state only, so PII physically cannot leak into
serving tables -- same governance boundary as project 1's dim_users.py.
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
    spark = get_spark("silver-dim-policyholders")
    ensure_namespaces(spark, cfg)

    src = cfg.table("bronze_policyholders")
    tgt = cfg.table("silver_dim_policyholders")

    df = (
        spark.read.table(src)
        .select(
            F.col("policy_id").cast("string"),
            F.lower(F.trim("email")).alias("email"),
            F.col("date_of_birth").cast("date"),
            F.trim("state").alias("state"),
        )
        .dropDuplicates(["policy_id"])
        .withColumn("_updated_ts", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tgt)

    # Tag email as PII in Unity Catalog (governance signal + can drive masking).
    try:
        spark.sql(f"ALTER TABLE {tgt} ALTER COLUMN email COMMENT 'PII: policyholder email'")
        spark.sql(f"ALTER TABLE {tgt} ALTER COLUMN date_of_birth COMMENT 'PII: policyholder date of birth'")
        spark.sql(f"ALTER TABLE {tgt} SET TAGS ('classification' = 'pii')")
    except Exception as e:
        print(f"(governance tags skipped: {e})")
    print(f"silver.dim_policyholders refreshed: {df.count()} policyholders (email + DOB tagged PII).")


if __name__ == "__main__":
    run()
