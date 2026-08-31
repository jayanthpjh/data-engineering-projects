"""Small helpers so the pipeline modules stay focused on logic.

On Databricks a `spark` session already exists; `get_spark()` returns it. Run
locally (with pyspark + delta installed) and it builds a Delta-enabled local
session so the same modules are unit-testable off-cluster. Identical to
ecommerce-lakehouse-databricks's and insurance-claims-lakehouse-azure's
versions -- this layer has nothing cloud-specific in it.
"""
from __future__ import annotations


def get_spark(app_name: str = "logistics-lakehouse"):
    # Prefer the ambient Databricks/session Spark if present.
    try:
        from pyspark.sql import SparkSession
        active = SparkSession.getActiveSession()
        if active is not None:
            return active
    except Exception:
        pass

    # Local fallback: Delta-enabled SparkSession (dev/test only).
    from pyspark.sql import SparkSession
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    try:
        from delta import configure_spark_with_delta_pip
        return configure_spark_with_delta_pip(builder).getOrCreate()
    except Exception:
        return builder.getOrCreate()


def ensure_namespaces(spark, cfg) -> None:
    """Create catalog + bronze/silver/gold schemas if they don't exist."""
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {cfg.catalog}")
    for layer in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.schema_fqn(layer)}")


def table_exists(spark, fqn: str) -> bool:
    try:
        return spark.catalog.tableExists(fqn)
    except Exception:
        return False
