"""Data quality: observe-then-enforce.

Each check returns a DQResult (name, passed, metric, detail). `run_checks`
logs them all; `enforce` raises on any failure so an ADF pipeline activity
fails loudly. Following the reference project's discipline, thresholds are
calibrated by running log-only for a while before wiring enforce.

Signature check for this project: `quote_rescued_rate` -- the fraction of
quote events with a non-null `_rescued_data`. A spike means underwriting
shipped a new product/rider field (or a bad value) upstream, and it's only
detectable BECAUSE we kept a rescued column instead of dropping the fields.

This check is scoped to the LATEST INGEST BATCH ONLY (rows sharing bronze's
max `_ingest_ts`), not the table's entire lifetime -- baked in from day one
here. ecommerce-lakehouse-databricks discovered the hard way (its INC-7)
that scoping to all-time history means one resolved incident blocks the DQ
gate forever, even after the source data is clean again. Depends on
stream_quotes_autoloader.py stamping one deterministic _ingest_ts per run.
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

    # 1) silver.claims not empty
    claims = spark.read.table(cfg.table("silver_claims"))
    n_claims = claims.count()
    results.append(DQResult("claims_row_count", n_claims > 0, n_claims, "silver.claims must be non-empty"))

    # 2) no null business keys in claims
    null_keys = claims.filter(F.col("claim_id").isNull() | F.col("policy_id").isNull()).count()
    results.append(DQResult("claims_null_keys", null_keys == 0, null_keys, "claim_id/policy_id must be non-null"))

    # 3) referential integrity: every claim's policyholder exists in dim_policyholders
    policyholders = spark.read.table(cfg.table("silver_dim_policyholders")).select("policy_id")
    orphans = claims.select("policy_id").distinct().join(policyholders, "policy_id", "left_anti").count()
    results.append(DQResult("claims_policyholder_fk", orphans == 0, orphans, "claims.policy_id must exist in dim_policyholders"))

    # 4) quote-event rescued-data rate (schema-drift canary) -- latest batch only
    quotes_all = spark.read.table(cfg.table("bronze_quotes"))
    latest_ts = quotes_all.agg(F.max("_ingest_ts").alias("m")).collect()[0]["m"]
    quotes = quotes_all.filter(F.col("_ingest_ts") == F.lit(latest_ts))
    total = quotes.count()
    rescued = quotes.filter(F.col("_rescued_data").isNotNull()).count()
    rate = _rate(rescued, total)
    results.append(DQResult("quote_rescued_rate", rate <= rescued_rate_threshold, rate,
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
