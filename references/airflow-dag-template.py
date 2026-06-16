"""Airflow pipeline: ingestion_{{name}}_pipeline.

Orchestration only. Compute lives in jobs/ and runs inside the pod image.
File naming: ingestion_{{name}}_pipeline.py
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

from lib.utils.config import load_config
from lib.utils.logger import get_logger

logger = get_logger(__name__)

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _build_pod_task(dag: DAG, task_id: str, args: list[str]) -> KubernetesPodOperator:
    """Construct a KubernetesPodOperator running the containerized job."""
    config = load_config()
    logger.info("Building pod task", extra={"extra_fields": {"task_id": task_id}})
    return KubernetesPodOperator(
        task_id=task_id,
        name=task_id,
        namespace="data-pipelines",
        image="{{project_name}}:latest",
        cmds=["python", "-m", "jobs.ingestion.ingestion_{{name}}_job"],
        arguments=args,
        labels={"env": config.env, "pipeline": "ingestion_{{name}}"},
        get_logs=True,
        is_delete_operator_pod=True,
        dag=dag,
    )


with DAG(
    dag_id="ingestion_{{name}}_pipeline",
    description="Ingestion pipeline for {{name}}",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "{{name}}"],
) as dag:
    ingest = _build_pod_task(dag, task_id="ingest_{{name}}", args=["--mode", "full"])
    ingest
