"""PySpark job: ingestion_{{name}}_job.

Compute unit. Reads a source, transforms, writes to an Iceberg table.
File naming: ingestion_{{name}}_job.py
Invoke: python -m jobs.ingestion.ingestion_{{name}}_job
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lib.utils.config import load_config
from lib.utils.logger import get_logger

logger = get_logger(__name__)

CATALOG = "glue_catalog"
NAMESPACE = "ingestion"
TABLE = f"{CATALOG}.{NAMESPACE}.{{name}}"


def build_spark(warehouse: str) -> SparkSession:
    """Create a SparkSession configured with an Iceberg catalog on S3."""
    return (
        SparkSession.builder.appName("ingestion_{{name}}_job")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .getOrCreate()
    )


def read_source(spark: SparkSession, path: str) -> DataFrame:
    """Read raw input data."""
    logger.info("Reading source", extra={"extra_fields": {"path": path}})
    return spark.read.parquet(path)


def transform(df: DataFrame) -> DataFrame:
    """Apply transformations and add an ingestion timestamp."""
    return df.withColumn("ingested_at", F.current_timestamp())


def write_iceberg(df: DataFrame) -> None:
    """Append the transformed frame to the Iceberg table."""
    logger.info("Writing", extra={"extra_fields": {"table": TABLE}})
    df.writeTo(TABLE).append()


def main() -> None:
    config = load_config()
    warehouse = str(config.connections.get("warehouse", "s3://CHANGE_ME/warehouse"))
    source = str(config.connections.get("source", "s3://CHANGE_ME/raw/{{name}}"))
    spark = build_spark(warehouse)
    try:
        write_iceberg(transform(read_source(spark, source)))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
