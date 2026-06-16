# engineering-repo-bootstrap

A Claude Code skill that scaffolds a complete, production-ready data engineering repository from scratch — in a single conversation turn.

## What it does

When invoked, the skill:

1. Asks six stack questions in one message (orchestrator, compute engines, storage format, query engine, Docker)
2. Prints a confirmation summary and waits for approval
3. Generates every file needed to start working immediately: `pyproject.toml`, `Taskfile.yml`, pre-commit config, CI/CD workflows, `lib/` scaffolding, sample pipelines and jobs, `CLAUDE.md`, and more

The architecture and tooling are **opinionated and locked** (UV, ruff, mypy, pytest, Taskfile). Only the stack choices vary per project.

## Supported stack choices

| Dimension | Options |
|---|---|
| Orchestrator | Airflow/MWAA, Prefect, Step Functions, none |
| Compute | PySpark, DuckDB, AWS Lambda, plain Python (multi-select) |
| Storage | Apache Iceberg on S3, Delta Lake, plain S3/Parquet, relational DB |
| Query engine | Athena, Trino, ClickHouse, Snowflake, none (multi-select) |
| Docker | yes / no |

## Repository structure

```
{{project_name}}/
├── pipelines/            # Orchestration only (DAGs, flows, ASL definitions)
│   ├── ingestion/
│   ├── transformation/
│   └── export/
├── jobs/                 # Compute only (PySpark, Lambda handlers, Python jobs)
│   ├── ingestion/
│   ├── transformation/
│   └── export/
├── lib/                  # Shared internal package (installed editable)
├── tests/
├── config/               # dev / staging / prod YAML skeletons
├── scripts/
├── docker/
├── .github/workflows/
└── docs/decisions/
```

## Contents of this repo

- `SKILL.md` — the full skill definition consumed by Claude Code
- `references/` — templates and lookup tables used during generation:
  - Pipeline templates: Airflow DAG, Prefect flow, Step Function ASL
  - Job templates: PySpark/Iceberg, DuckDB, Lambda handler
  - CI/CD: GitHub Actions `ci.yml` and `deploy.yml`
  - `taskfile-template.yml` — base Taskfile
  - `stack-matrix.md` — dependency and template lookup table
  - `lib-templates/` — shared `logger.py` and `config.py` copied verbatim into every generated repo

## Installation

Copy `SKILL.md` and the `references/` directory into your Claude Code skills folder:

```bash
cp -r . ~/.claude/skills/engineering-repo-bootstrap/
```

Claude Code will pick it up automatically on the next session start.
