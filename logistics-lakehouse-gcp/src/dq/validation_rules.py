"""Data quality: observe-then-enforce.

Each check returns a DQResult (name, passed, metric, detail). `run_checks`
logs them all; `enforce` raises on any failure so a Cloud Composer task
fails loudly. Following the reference projects' discipline, thresholds are
calibrated by running log-only for a while before wiring enforce.

Signature check for this project: `shipment_rescued_rate` -- the fraction of
shipment events with a non-null `_rescued_data`. A spike means a carrier
shipped a new integration field (harmless, evolves) or a cold-chain sensor
started emitting a fault code instead of a real reading (a real problem) --
and it's only detectable BECAUSE we kept a rescued column instead of
dropping the fields.

This check is scoped to the LATEST INGEST BATCH ONLY (rows sharing bronze's
max `_ingest_ts`), not the table's entire lifetime -- baked in from day one
here, same as project 2. ecommerce-lakehouse-databricks discovered the hard
way (its INC-7) that scoping to all-time history means one resolved
incident blocks the DQ gate forever, even after the source data is clean
again. Depends on stream_shipments_autoloader.py stamping one deterministic
_ingest_ts per run.
"""
from __future__ import annotations
from dataclasses import dataclass
import sys, os
_this_file = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(_this_file)), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark


@dataclass
class DQResult:
    name: str
    passed: bool
    metric: float
    detail: str = ""


def _rate(num, den):
    return float(num) / float(den) if den else 0.0


def run_checks(rescued_rate_threshold: float = 0.05):
    from pyspark.sql import functions as F
    cfg = load_config()
    spark = get_spark("dq-checks")
    results: list[DQResult] = []

    # 1) silver.orders not empty
    orders = spark.read.table(cfg.table("silver_orders"))
    n_orders = orders.count()
    results.append(DQResult("orders_row_count", n_orders > 0, n_orders, "silver.orders must be non-empty"))

    # 2) no null business keys in orders
    null_keys = orders.filter(F.col("order_id").isNull() | F.col("customer_id").isNull()).count()
    results.append(DQResult("orders_null_keys", null_keys == 0, null_keys, "order_id/customer_id must be non-null"))

    # 3) referential integrity: every order's customer and warehouse exist
    customers = spark.read.table(cfg.table("silver_dim_customers")).select("customer_id")
    cust_orphans = orders.select("customer_id").distinct().join(customers, "customer_id", "left_anti").count()
    results.append(DQResult("orders_customer_fk", cust_orphans == 0, cust_orphans, "orders.customer_id must exist in dim_customers"))

    warehouses = spark.read.table(cfg.table("silver_dim_warehouses")).select("warehouse_id")
    wh_orphans = orders.select("warehouse_id").distinct().join(warehouses, "warehouse_id", "left_anti").count()
    results.append(DQResult("orders_warehouse_fk", wh_orphans == 0, wh_orphans, "orders.warehouse_id must exist in dim_warehouses"))

    # 4) shipment-event rescued-data rate (schema-drift canary) -- latest batch only
    shipments_all = spark.read.table(cfg.table("bronze_shipments"))
    latest_ts = shipments_all.agg(F.max("_ingest_ts").alias("m")).collect()[0]["m"]
    shipments = shipments_all.filter(F.col("_ingest_ts") == F.lit(latest_ts))
    total = shipments.count()
    rescued = shipments.filter(F.col("_rescued_data").isNotNull()).count()
    rate = _rate(rescued, total)
    results.append(DQResult("shipment_rescued_rate", rate <= rescued_rate_threshold, rate,
                            f"latest-batch rescued rate {rate:.3f} (n={total}) must be <= {rescued_rate_threshold}"))

    for r in results:
        status = "PASS" if r.passed else "FAIL"
        print(f"[DQ][{status}] {r.name}: metric={r.metric} -- {r.detail}")
    return results


def enforce(**kwargs):
    results = run_checks(**kwargs)
    failed = [r for r in results if not r.passed]
    if failed:
        names = ", ".join(r.name for r in failed)
        raise ValueError(f"Data quality failed: {names}")
    print("All data quality checks passed.")


if __name__ == "__main__":
    enforce()
