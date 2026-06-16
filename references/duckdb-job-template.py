"""DuckDB job: ingestion_{{name}}_job.

Compute unit. Reads S3 Parquet, transforms with SQL, writes back to S3.
File naming: ingestion_{{name}}_job.py
Invoke: python -m jobs.ingestion.ingestion_{{name}}_job
"""

from __future__ import annotations

import duckdb

from lib.utils.config import load_config
from lib.utils.logger import get_logger

logger = get_logger(__name__)


def connect() -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection with httpfs configured for S3 access."""
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region='us-east-1';")
    return con


def run(con: duckdb.DuckDBPyConnection, source: str, destination: str) -> int:
    """Transform source Parquet and write the result to destination."""
    logger.info("Transforming", extra={"extra_fields": {"source": source}})
    con.execute(
        """
        COPY (
            SELECT *, current_timestamp AS ingested_at
            FROM read_parquet($source)
        ) TO $dest (FORMAT PARQUET)
        """,
        {"source": source, "dest": destination},
    )
    count: int = con.execute(
        "SELECT count(*) FROM read_parquet($source)", {"source": source}
    ).fetchone()[0]
    return count


def main() -> None:
    config = load_config()
    source = str(config.connections.get("source", "s3://CHANGE_ME/raw/{{name}}/*.parquet"))
    destination = str(config.connections.get("destination", "s3://CHANGE_ME/curated/{{name}}.parquet"))
    con = connect()
    try:
        rows = run(con, source, destination)
        logger.info("Done", extra={"extra_fields": {"rows": rows}})
    finally:
        con.close()


if __name__ == "__main__":
    main()
