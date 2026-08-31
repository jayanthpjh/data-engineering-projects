"""Pipeline A (STREAMING) — bronze shipment tracking ingest with Auto Loader.

Signature technique of this file: the **rescued data column** (same
mechanism as ecommerce-lakehouse-databricks's clickstream ingest and
insurance-claims-lakehouse-azure's quote ingest).

Shipment scan events drift constantly — a new carrier integration adds
fields (customs status, a new scan-facility code), and IoT cold-chain
sensors occasionally emit a fault code instead of a real temperature
reading. A fixed schema would silently drop those fields or corrupt a
compliance-relevant number; that's not just a broken dashboard here, it can
mean an undetected cold-chain breach. Auto Loader's `rescuedDataColumn`
instead captures anything that doesn't match the current schema into
`_rescued_data`, so nothing is ever lost and drift is *observable* (see the
DQ rescued-rate check in src/dq/validation_rules.py).

Auto Loader also handles incremental file discovery and schema evolution, so
reruns only pick up new files and new columns are added automatically.

Run on Databricks:
    %run this file, or as a Cloud Composer / Databricks job task; it uses
    the ambient spark session.

Trigger:
    availableNow -> process everything currently landed, then stop (ideal
    for demos and Composer-triggered micro-batches). Swap to processingTime
    for an always-on stream (see `_trigger()`).
"""
from __future__ import annotations
import sys, os

_this_file = globals().get("__file__") or sys._getframe().f_code.co_filename
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(_this_file)), "..", ".."))
from src.common.config import load_config
from src.common.spark_utils import get_spark, ensure_namespaces

RESCUED_COL = "_rescued_data"


def _trigger(spark_stream, cfg):
    mode = cfg.streaming.get("trigger", "availableNow")
    if mode == "availableNow":
        return spark_stream.trigger(availableNow=True)
    # always-on default
    return spark_stream.trigger(processingTime="30 seconds")


def build_stream():
    from pyspark.sql import functions as F
    from datetime import datetime, timezone

    # Captured once in Python (not F.current_timestamp(), which can vary
    # subtly across partitions/tasks) so every row this run writes shares one
    # exact _ingest_ts. src/dq/validation_rules.py relies on this to scope the
    # rescued-rate check to "this run's batch" instead of the table's entire
    # lifetime history -- learned the hard way in ecommerce-lakehouse-databricks
    # (INC-7); baked in correctly from day one here, same as project 2.
    run_ts = datetime.now(timezone.utc)

    cfg = load_config()
    spark = get_spark("bronze-shipments-autoloader")
    ensure_namespaces(spark, cfg)

    source_path = cfg.raw_path("shipments")
    schema_loc = cfg.schema_location("shipments")
    checkpoint = cfg.checkpoint_path("bronze_shipments")
    target = cfg.table("bronze_shipments")

    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", schema_loc)
        # --- the rescued data column: never drop an unexpected field ---
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("rescuedDataColumn", RESCUED_COL)
        # infer everything as string first, then cast in silver (robust to dirty input) --
        # EXCEPT temperature_c, which we pin to DOUBLE via a schema hint. Hinted fields
        # are the one case where a bad value can't just fall through as a harmless string:
        # a non-numeric cold-chain sensor reading now genuinely fails the cast and lands
        # in _rescued_data, which is what actually exercises the rescue mechanism end to
        # end -- same lesson learned the hard way in project 1 (inferColumnTypes=false
        # alone is not enough to force a real cast failure).
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaHints", "temperature_c DOUBLE")
        .option("cloudFiles.maxFilesPerTrigger", cfg.streaming.get("max_files_per_trigger", 1000))
        .load(source_path)
    )

    enriched = (
        reader.withColumn("_ingest_ts", F.lit(run_ts))
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

    writer = (
        enriched.writeStream.format("delta")
        .option("checkpointLocation", checkpoint)
        .option("mergeSchema", "true")
        .outputMode("append")
        .queryName("bronze_shipments")
    )
    query = _trigger(writer, cfg).toTable(target)
    return query


if __name__ == "__main__":
    q = build_stream()
    q.awaitTermination()
    print("bronze.shipment_events updated (rescued column active).")
