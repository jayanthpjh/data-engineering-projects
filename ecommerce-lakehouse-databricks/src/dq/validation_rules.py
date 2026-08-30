"""Data quality: observe-then-enforce.

Each check returns a DQResult (name, passed, metric, detail). `run_checks`
logs them all; `enforce` raises on any failure so an Airflow task fails loudly.
Following the reference project's discipline, thresholds are calibrated by
running log-only for a while before wiring enforce (see Phase 5).

Signature check for this project: `rescued_data_rate` — the fraction of
clickstream rows with a non-null `_rescued_data`. A spike means the upstream
schema drifted (Phase 8 incident), and it's only detectable BECAUSE we kept a
rescued column instead of dropping the fields.

This check is scoped to the LATEST INGEST BATCH ONLY (rows sharing bronze's
max `_ingest_ts`), not the table's entire lifetime. Scoping to all-time
history would mean one resolved incident blocks the DQ gate forever, even
after the source data is clean again — a real gap found while testing this
project (see docs/runbook.md INC-7) and fixed by having
stream_clickstream_autoloader.py stamp one deterministic _ingest_ts per run.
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
    null_keys = orders.filter(F.col("order_id").isNull() | F.col("product_id").isNull()).count()
    results.append(DQResult("orders_null_keys", null_keys == 0, null_keys, "order_id/product_id must be non-null"))

    # 3) referential integrity: every ordered product exists in dim_products
    products = spark.read.table(cfg.table("silver_dim_products")).select("product_id")
    orphans = orders.select("product_id").distinct().join(products, "product_id", "left_anti").count()
    results.append(DQResult("orders_product_fk", orphans == 0, orphans, "orders.product_id must exist in dim_products"))

    # 4) clickstream rescued-data rate (schema-drift canary) — latest batch only
    clicks_all = spark.read.table(cfg.table("bronze_clickstream"))
    latest_ts = clicks_all.agg(F.max("_ingest_ts").alias("m")).collect()[0]["m"]
    clicks = clicks_all.filter(F.col("_ingest_ts") == F.lit(latest_ts))
    total = clicks.count()
    rescued = clicks.filter(F.col("_rescued_data").isNotNull()).count()
    rate = _rate(rescued, total)
    results.append(DQResult("clickstream_rescued_rate", rate <= rescued_rate_threshold, rate,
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
