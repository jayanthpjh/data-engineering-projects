"""Pipeline B (BATCH) — silver.claims via Change Data Capture (MERGE).

This is the CDC heart of the project, same algorithm as
ecommerce-lakehouse-databricks's silver_orders_cdc.py, applied to a claim's
lifecycle instead of an order's. bronze.claims_changes is an append-only feed
of I/U/D events (a claim moves FNOL -> INVESTIGATING -> APPROVED/DENIED ->
PAID -> CLOSED, or is withdrawn). silver.claims must be the **current
state**: exactly one row per live claim_id, updates applied, deletes
removed -- and it must be **idempotent** so an ADF pipeline retry never
double-applies a change.

Algorithm:
  1. Read only NEW change rows from bronze (by _ingest_ts watermark).
  2. Dedup to the LATEST change per claim_id (row_number over _change_ts) so a
     batch containing several status changes for one claim in one day (very
     common -- a claim can move INVESTIGATING -> APPROVED same day) resolves
     deterministically.
  3. MERGE into silver.claims on claim_id:
        WHEN MATCHED AND op = 'D'    THEN DELETE   (withdrawn claim)
        WHEN MATCHED                 THEN UPDATE
        WHEN NOT MATCHED AND op<>'D' THEN INSERT
     (a delete for a claim we've never seen is correctly a no-op.)

Why MERGE and not truncate+reload: applies only the delta, preserves history
implicitly (bronze keeps everything), and is safe to rerun.
"""
from __future__ import annotations
import sys, os

_this_file = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(_this_file)), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark, ensure_namespaces

SILVER_DDL = """
    claim_id STRING, policy_id STRING, claim_type STRING, status STRING,
    reserve_amount DECIMAL(18,2), paid_amount DECIMAL(18,2), claim_opened_ts TIMESTAMP,
    _change_ts TIMESTAMP, _updated_ts TIMESTAMP
"""


def _high_watermark(spark, silver_fqn):
    """Latest bronze ingest already reflected in silver; None on first run."""
    from src.common.spark_utils import table_exists
    if not table_exists(spark, silver_fqn):
        return None
    row = spark.sql(f"SELECT max(_updated_ts) AS wm FROM {silver_fqn}").collect()[0]
    return row["wm"]


def run():
    from pyspark.sql import functions as F, Window
    from delta.tables import DeltaTable

    cfg = load_config()
    spark = get_spark("silver-claims-cdc")
    ensure_namespaces(spark, cfg)

    bronze = cfg.table("bronze_claims")
    silver = cfg.table("silver_claims")

    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver} ({SILVER_DDL}) USING DELTA")

    # 1) incremental read of new changes only
    wm = _high_watermark(spark, silver)
    changes = spark.read.table(bronze)
    if wm is not None:
        changes = changes.filter(F.col("_ingest_ts") > F.lit(wm))

    if changes.limit(1).count() == 0:
        print("No new claim changes; silver.claims already current.")
        return

    # 2) collapse to latest change per claim_id
    w = Window.partitionBy("claim_id").orderBy(F.col("_change_ts").desc(), F.col("_ingest_ts").desc())
    latest = (
        changes.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            "claim_id", "op", "_change_ts", "policy_id", "claim_type",
            "status", "reserve_amount", "paid_amount", "claim_opened_ts",
        )
        .withColumn("_updated_ts", F.col("_change_ts"))
    )

    # 3) CDC MERGE
    tgt = DeltaTable.forName(spark, silver)
    (
        tgt.alias("t")
        .merge(latest.alias("s"), "t.claim_id = s.claim_id")
        .whenMatchedDelete(condition="s.op = 'D'")
        .whenMatchedUpdate(set={
            "policy_id": "s.policy_id", "claim_type": "s.claim_type",
            "status": "s.status", "reserve_amount": "s.reserve_amount",
            "paid_amount": "s.paid_amount", "claim_opened_ts": "s.claim_opened_ts",
            "_change_ts": "s._change_ts", "_updated_ts": "s._updated_ts",
        })
        .whenNotMatchedInsert(condition="s.op <> 'D'", values={
            "claim_id": "s.claim_id", "policy_id": "s.policy_id",
            "claim_type": "s.claim_type", "status": "s.status",
            "reserve_amount": "s.reserve_amount", "paid_amount": "s.paid_amount",
            "claim_opened_ts": "s.claim_opened_ts", "_change_ts": "s._change_ts",
            "_updated_ts": "s._updated_ts",
        })
        .execute()
    )
    n = spark.read.table(silver).count()
    print(f"CDC MERGE applied. silver.claims now holds {n} current claims.")


if __name__ == "__main__":
    run()
