"""Bronze reference ingest -- warehouses.csv / carriers.csv / customers.csv ->
bronze.warehouses / bronze.carriers / bronze.customers.

Small, slowly-changing reference dims land as flat CSVs in the raw zone
(`raw/reference/`). This is a full-refresh overwrite each run (these files
are tiny relative to shipments/orders); silver/dim_warehouses.py,
silver/dim_carriers.py, and silver/dim_customers.py read from the tables
this script produces.

Wired into the DAB job (and the Cloud Composer DAG, Track B) as a real
dependency for the three dim tasks from day one --
ecommerce-lakehouse-databricks learned the hard way (INC-8) that a
reference load left as a manual, undocumented step gets skipped and
produces TABLE_OR_VIEW_NOT_FOUND downstream.
"""
from __future__ import annotations
import sys, os

_this_file = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(_this_file)), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark, ensure_namespaces

WAREHOUSES_DDL = "warehouse_id STRING, name STRING, region STRING"
CARRIERS_DDL = "carrier_code STRING, name STRING, service_level STRING"
CUSTOMERS_DDL = "customer_id STRING, email STRING, shipping_address STRING, region STRING"


def ingest():
    cfg = load_config()
    spark = get_spark("bronze-reference-ingest")
    ensure_namespaces(spark, cfg)

    ref_dir = cfg.raw_path("reference")

    warehouses = (
        spark.read.option("header", "true").schema(WAREHOUSES_DDL)
        .csv(f"{ref_dir}/warehouses.csv")
    )
    warehouses.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        cfg.table("bronze_warehouses")
    )
    print(f"bronze.warehouses loaded: {warehouses.count()} rows.")

    carriers = (
        spark.read.option("header", "true").schema(CARRIERS_DDL)
        .csv(f"{ref_dir}/carriers.csv")
    )
    carriers.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        cfg.table("bronze_carriers")
    )
    print(f"bronze.carriers loaded: {carriers.count()} rows.")

    # Raw load only here -- no PII tagging yet. That happens in silver
    # (dim_customers.py), same governance boundary as project 2's
    # bronze.policyholders -> silver.dim_policyholders.
    customers_path = f"{ref_dir}/customers.csv"
    customers = (
        spark.read.option("header", "true").schema(CUSTOMERS_DDL)
        .csv(customers_path)
    )
    customers.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        cfg.table("bronze_customers")
    )
    print(f"bronze.customers loaded: {customers.count()} rows.")


if __name__ == "__main__":
    ingest()
