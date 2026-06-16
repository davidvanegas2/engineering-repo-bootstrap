"""Prefect pipeline: ingestion_{{name}}_pipeline.

Orchestration only. Heavy compute belongs in jobs/.
File naming: ingestion_{{name}}_pipeline.py
"""

from __future__ import annotations

from typing import Any

from prefect import flow, task

from lib.utils.config import AppConfig, load_config
from lib.utils.logger import get_logger

logger = get_logger(__name__)


@task(retries=2, retry_delay_seconds=300)
def extract(config: AppConfig) -> list[dict[str, Any]]:
    """Read raw records from the source."""
    logger.info("Extracting", extra={"extra_fields": {"env": config.env}})
    # Delegate real work to a job module in jobs/ingestion/.
    return []


@task
def load(records: list[dict[str, Any]]) -> int:
    """Write records to the destination; return row count."""
    logger.info("Loading", extra={"extra_fields": {"count": len(records)}})
    return len(records)


@flow(name="ingestion_{{name}}_pipeline")
def ingestion_{{name}}_pipeline() -> int:
    """Entry point for the {{name}} ingestion flow."""
    config = load_config()
    records = extract(config)
    return load(records)


if __name__ == "__main__":
    ingestion_{{name}}_pipeline()
