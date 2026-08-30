"""Bronze reference ingest — products.csv / users.csv -> bronze.products / bronze.users.

Small, slowly-changing reference dims land as flat CSVs in the raw zone
(`raw/reference/`). This is a full-refresh overwrite each run (these files
are tiny relative to orders/clickstream); silver/dim_products.py and
silver/dim_users.py read from the tables this script produces.

This step was originally documented as a one-off manual notebook snippet in
PLAYBOOK.md — promoted to a real, rerunnable script after Track A testing
showed silver_dim_products/silver_dim_users failing with
TABLE_OR_VIEW_NOT_FOUND because that manual step was easy to skip.
"""
from __future__ import annotations
import sys, os

_this_file = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(_this_file)), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark, ensure_namespaces

PRODUCTS_DDL = "product_id STRING, name STRING, category STRING, unit_price DECIMAL(18,2)"
USERS_DDL = "user_id STRING, email STRING, country STRING, signup_ts TIMESTAMP"


def ingest():
    cfg = load_config()
    spark = get_spark("bronze-reference-ingest")
    ensure_namespaces(spark, cfg)

    ref_dir = cfg.raw_path("reference")

    products = (
        spark.read.option("header", "true").schema(PRODUCTS_DDL)
        .csv(f"{ref_dir}/products.csv")
    )
    products.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        cfg.table("bronze_products")
    )
    print(f"bronze.products loaded: {products.count()} rows.")

    users = (
        spark.read.option("header", "true").schema(USERS_DDL)
        .csv(f"{ref_dir}/users.csv")
    )
    users.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        cfg.table("bronze_users")
    )
    print(f"bronze.users loaded: {users.count()} rows.")


if __name__ == "__main__":
    ingest()
