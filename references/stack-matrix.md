# Stack → dependency & template matrix

Consulted at generation time only. Maps each runtime answer to the dependencies
to add to `pyproject.toml` and the reference template to use.

**Multiple selections:** compute and query-engine are multi-select. When more
than one is chosen, take the **union** of their dependency rows (de-duplicated)
and generate one sample job per selected compute engine. The job filenames stay
conventional and coexist in `jobs/ingestion/` — e.g. a Lambda ingestor at
`jobs/ingestion/{{name}}_lambda/handler.py` alongside a PySpark transformer at
`jobs/ingestion/ingestion_{{name}}_job.py`. This is exactly what the
many-to-many `pipelines/` ↔ `jobs/` design is for; do not force a single choice.

## Orchestrator

| Choice | Deps to add | Sample pipeline template | Target path |
|---|---|---|---|
| Airflow/MWAA | `apache-airflow`, `apache-airflow-providers-cncf-kubernetes` | `references/airflow-dag-template.py` (uses `KubernetesPodOperator`) | `pipelines/ingestion/ingestion_{{name}}_pipeline.py` |
| Prefect | `prefect` | `references/prefect-flow-template.py` | `pipelines/ingestion/ingestion_{{name}}_pipeline.py` |
| Step Functions | _(none)_ | `references/step-function-template.asl.json` | `pipelines/ingestion/ingestion_{{name}}_step_function.asl.json` |
| none | _(none)_ | _(skip; leave `pipelines/` dirs with `.gitkeep`)_ | — |

## Compute

| Choice | Deps to add | Sample job template | Target path |
|---|---|---|---|
| PySpark | `pyspark` | `references/pyspark-iceberg-job-template.py` | `jobs/ingestion/ingestion_{{name}}_job.py` |
| DuckDB | `duckdb` | `references/duckdb-job-template.py` | `jobs/ingestion/ingestion_{{name}}_job.py` |
| AWS Lambda | _(none beyond stdlib)_ | `references/lambda-handler-template.py` + per-lambda `Dockerfile` | `jobs/ingestion/{{name}}_lambda/handler.py` |
| plain Python | _(none)_ | minimal typed Python job (write inline) | `jobs/ingestion/ingestion_{{name}}_job.py` |

**Filename collisions:** Lambda uses its own folder, so it never collides. But
if two *non-Lambda* compute engines are selected (e.g. PySpark **and** DuckDB),
both would map to `ingestion_{{name}}_job.py`. Disambiguate by giving each a
distinct `{{name}}`, e.g. `ingestion_orders_spark_job.py` and
`ingestion_orders_duckdb_job.py` — never overwrite one with the other. Confirm
the chosen names in the Step 2 summary.

## Storage / table format

| Choice | Deps to add | Notes |
|---|---|---|
| Apache Iceberg on S3 | `pyiceberg` | Iceberg catalog config already in the PySpark template |
| Delta Lake | `deltalake` (or `delta-spark` with PySpark) | — |
| plain S3/Parquet | `pyarrow`, `s3fs` | — |
| relational DB | `sqlalchemy` + the relevant driver | — |

## Query engine / warehouse

| Choice | Deps to add | `.env.example` line |
|---|---|---|
| Athena | `pyathena` | — |
| Trino | `trino` | — |
| ClickHouse | `clickhouse-connect` | `CLICKHOUSE_HOST=` |
| Snowflake | `snowflake-connector-python` | `SNOWFLAKE_ACCOUNT=` |
| none | _(none)_ | — |

## Docker = no

- Leave `docker/` with only a `.gitkeep`.
- Keep `docker-build` / `docker-push` tasks in the Taskfile but they remain
  inert (no image is built); optionally add a comment noting Docker is disabled.
- `deploy.yml`: skip the build-and-push job (or omit `deploy.yml` entirely if
  the user prefers no deploy workflow without Docker).
