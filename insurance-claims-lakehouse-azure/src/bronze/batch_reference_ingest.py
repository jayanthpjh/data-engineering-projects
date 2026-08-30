"""Bronze reference ingest -- products.csv / agents.csv / policyholders.csv ->
bronze.products / bronze.agents / bronze.policyholders.

Small, slowly-changing reference dims land as flat CSVs in the raw zone
(`raw/reference/`). This is a full-refresh overwrite each run (these files
are tiny relative to claims/quotes); silver/dim_products.py,
silver/dim_agents.py, and silver/dim_policyholders.py read from the tables
this script produces.

Wired into the DAB job (and the ADF pipeline, Track B) as a real dependency
for the three dim tasks from day one -- ecommerce-lakehouse-databricks
learned the hard way (INC-8) that a reference load left as a manual,
undocumented step gets skipped and produces TABLE_OR_VIEW_NOT_FOUND
downstream.
"""
from __future__ import annotations
import sys, os

_this_file = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(_this_file)), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark, ensure_namespaces

PRODUCTS_DDL = "product_code STRING, name STRING, category STRING, base_premium DECIMAL(18,2)"
AGENTS_DDL = "agent_id STRING, name STRING, agency STRING, region STRING"
POLICYHOLDERS_DDL = "policy_id STRING, email STRING, date_of_birth DATE, state STRING"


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

    agents = (
        spark.read.option("header", "true").schema(AGENTS_DDL)
        .csv(f"{ref_dir}/agents.csv")
    )
    agents.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        cfg.table("bronze_agents")
    )
    print(f"bronze.agents loaded: {agents.count()} rows.")

    # Raw load only here -- no PII tagging yet. That happens in silver
    # (dim_policyholders.py), same governance boundary as project 1's
    # bronze.users -> silver.dim_users.
    policyholders_path = f"{ref_dir}/policyholders.csv"
    policyholders = (
        spark.read.option("header", "true").schema(POLICYHOLDERS_DDL)
        .csv(policyholders_path)
    )
    policyholders.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        cfg.table("bronze_policyholders")
    )
    print(f"bronze.policyholders loaded: {policyholders.count()} rows.")


if __name__ == "__main__":
    ingest()
