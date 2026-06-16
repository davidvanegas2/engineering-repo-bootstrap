---
name: engineering-repo-bootstrap
description: >-
  Scaffold a complete, production-ready data engineering repository from
  scratch. Use this skill whenever the user wants to bootstrap a data
  engineering repo, scaffold a new data project, set up a lakehouse project,
  initialize a data pipeline repo, create a new data engineering project, or
  start a data engineering repository from scratch — even if they don't use
  those exact words. Trigger on any request to stand up a new repo for
  pipelines, ETL/ELT jobs, PySpark/DuckDB/Lambda compute, Iceberg/Delta
  lakehouses, or orchestration with Airflow/Prefect/Step Functions. The skill
  interactively gathers stack choices, then generates every file (pyproject,
  Taskfile, pre-commit, CI/CD, CLAUDE.md, lib scaffolding, sample
  pipeline/job) needed to run immediately.
---

# Data Engineering Repo Bootstrap

This skill scaffolds a new data engineering repository with a fixed, opinionated
structure and tooling. The architecture decisions are **locked** — do not
re-derive or negotiate them. Only the *stack choices* are gathered at runtime.

## Workflow

1. **Ask the stack questions** (below) as a single plain-text numbered list in
   one message. Do **not** use an interactive picker/multiple-choice tool — ask
   in prose and let the user reply in one message.
2. **Print a confirmation summary** of the chosen stack and the structure to be
   created. **Wait for explicit user approval.** Do not generate any files
   before the user confirms.
3. **Generate every file** using the templates in `references/`, substituting
   `{{project_name}}` and `{{name}}` and stack-specific dependencies.
4. **End with a "Next Steps" checklist.**

### Execution notes (Claude Code)

- **Ask all questions as plain text, in one turn.** Do not call any interactive
  question/picker tool. Those tools cap the number of questions and force
  single-select, which breaks this skill (compute is multi-select; see below).
  A numbered list the developer answers inline is faster and avoids the cap.
- **Write real files with your file tools** (and `mkdir`/`cp`), creating them on
  disk under the new project directory. Do not emit copy-paste code blocks into
  the chat — this is an agentic session, not a chat answer.
- **The confirmation gate in step 2 is a hard stop.** Print the summary and
  yield your turn. Do not create directories or files until the user replies
  with approval.
- **Read reference files lazily, only at the moment you need them.** Do not read
  all of `references/` up front. Read `stack-matrix.md` once at the start of
  generation; read each pipeline/job/CI/Taskfile template only when writing that
  specific file. `references/lib-templates/*.py` should be **copied, never
  read** — they need no per-project logic, only a `{{project_name}}` docstring
  substitution. Reading files you don't need wastes the session's context.

## Step 1 — Gather Stack Choices

Present these as one numbered plain-text list and ask the user to answer all of
them in a single reply. Note which questions accept **multiple** selections.

1. **Project name** — root folder name and Python package name (snake_case).
   Fills `{{project_name}}`. *(single)*
2. **Orchestrator** — Airflow/MWAA, Prefect, Step Functions (standalone), or
   none. *(single)*
3. **Compute — select one or more** — PySpark, DuckDB, AWS Lambda (Python),
   plain Python. Multiple are common and supported (e.g. a Lambda S3-trigger
   ingestor **and** a PySpark-on-Glue transformer in the same repo). Generate
   one sample job per selected compute type and union their dependencies.
   *(multi)*
4. **Storage / table format** — Apache Iceberg on S3, Delta Lake, plain
   S3/Parquet, or a relational DB. *(single — a repo has one primary table
   format; if the user genuinely needs more, accept multiple and add all deps)*
5. **Query engine / warehouse — select zero or more** — Athena, Trino,
   ClickHouse, Snowflake, or none. *(multi)*
6. **Docker?** — yes or no (controls whether `docker/` and the Docker
   tasks/CI steps are populated). *(single)*

When the user gives multiple compute engines, the many-to-many
`pipelines/` ↔ `jobs/` design already accommodates it: place each sample job in
`jobs/ingestion/` under its own conventional filename (or `{{name}}_lambda/` for
Lambda), and merge the dependency sets from `stack-matrix.md`.

## Step 2 — Confirm

Print a summary like (list every selected compute engine and query engine):

```
About to scaffold `<project_name>`:
  Orchestrator: <choice>
  Compute:      <choice 1>, <choice 2>, ...
  Storage:      <choice>
  Query engine: <choice 1>, <choice 2>, ... (or none)
  Docker:       <yes/no>

This creates the full directory tree, pyproject.toml, Taskfile.yml,
pre-commit config, CI/CD workflows, lib/ scaffolding, CLAUDE.md, README,
and one sample pipeline + one sample job per selected compute engine.
Proceed? (yes/no)
```

Only continue after the user says yes.

## Locked Architecture (do not change)

### Directory tree

```
{{project_name}}/
├── pipelines/            # Orchestration ONLY (DAGs, flows, *.asl.json)
│   ├── ingestion/
│   ├── transformation/
│   └── export/
├── jobs/                 # Compute ONLY (PySpark, Python jobs, Lambda handlers)
│   ├── ingestion/
│   ├── transformation/
│   └── export/
├── lib/                  # Shared internal package, installed editable
│   ├── connectors/
│   ├── models/
│   └── utils/
├── tests/
│   ├── unit/
│   ├── integration/
│   └── conftest.py
├── config/
│   ├── dev.yaml
│   ├── staging.yaml
│   └── prod.yaml
├── scripts/
├── docker/
├── .github/
│   └── workflows/
├── docs/
│   └── decisions/
├── pyproject.toml
├── Taskfile.yml
├── .pre-commit-config.yaml
├── .env.example
├── CLAUDE.md
└── README.md
```

### Structural rules (encode these in CLAUDE.md)

- `pipelines/` holds orchestration logic only: DAG files, Prefect flows, Step
  Function `.asl.json` definitions.
- `jobs/` holds compute logic only: PySpark scripts, plain Python jobs, Lambda
  handler folders.
- Both `pipelines/` and `jobs/` always use the same three fixed domain
  subdirectories: `ingestion/`, `transformation/`, `export/`. No other domain
  names are permitted.
- Lambda handlers live in `jobs/{domain}/{name}_lambda/` with their own
  `handler.py` and `Dockerfile`.
- Step Function definitions live in
  `pipelines/{domain}/{name}_step_function.asl.json`.
- Streaming tools (Kafka consumers, Kinesis processors) are jobs inside
  `jobs/ingestion/` — they get no top-level folder.
- Infrastructure (IaC, CDK, Terraform) lives in a **separate repository**.
  Never scaffold it here.
- Boundary rule: if a file answers "what does this pipeline do?", it belongs
  here; if it answers "how is this resource deployed?", it belongs in the infra
  repo.

### Naming conventions (enforced via pre-commit + CLAUDE.md)

- Pipeline files: `{domain}_{name}_pipeline.py` (e.g. `ingestion_orders_pipeline.py`)
- Job files: `{domain}_{name}_job.py` (e.g. `transformation_orders_job.py`)
- Lambda handlers: `{domain}_{name}_lambda/handler.py`
- Step Function defs: `{domain}_{name}_step_function.asl.json`
- Do **not** enforce folder mirroring between `pipelines/` and `jobs/` — the
  relationship is many-to-many. Enforce naming instead.

### Tooling (always fixed, never optional)

- Package manager: **UV** (never pip or poetry)
- Linter + formatter: **ruff** (never flake8 or black)
- Type checker: **mypy**
- Test runner: **pytest**
- Task runner: **Taskfile** (never Makefile)
- Pre-commit: ruff, mypy, trailing-whitespace, end-of-file-fixer, naming checker

## Step 3 — Generate Files

Create the full tree first (including empty domain dirs with `.gitkeep`), then
write each file. Use these references:

| File to generate | Reference / notes |
|---|---|
| `Taskfile.yml` | `references/taskfile-template.yml` |
| `.github/workflows/ci.yml` | `references/github-actions-ci.yml` |
| `.github/workflows/deploy.yml` | `references/github-actions-deploy.yml` (only meaningful if Docker = yes) |
| Sample Airflow pipeline | `references/airflow-dag-template.py` → `pipelines/ingestion/ingestion_{{name}}_pipeline.py` |
| Sample Prefect pipeline | `references/prefect-flow-template.py` → `pipelines/ingestion/ingestion_{{name}}_pipeline.py` |
| Sample Step Function | `references/step-function-template.asl.json` → `pipelines/ingestion/ingestion_{{name}}_step_function.asl.json` |
| Sample PySpark job | `references/pyspark-iceberg-job-template.py` → `jobs/ingestion/ingestion_{{name}}_job.py` |
| Sample DuckDB job | `references/duckdb-job-template.py` → `jobs/ingestion/ingestion_{{name}}_job.py` |
| Sample Lambda | `references/lambda-handler-template.py` → `jobs/ingestion/{{name}}_lambda/handler.py` |

Copy `lib/utils/logger.py` and `lib/utils/config.py` **verbatim** from
`references/lib-templates/` — do not read them into context, just copy them to
`lib/utils/` and replace `{{project_name}}` in their docstrings.

Generate `pyproject.toml`, `.pre-commit-config.yaml`, `.env.example`,
`CLAUDE.md`, `config/*.yaml`, `tests/conftest.py`, and `README.md` directly
from the specs below.

### Stack → dependency / template mapping

For the dependencies to add to `pyproject.toml`, which sample
pipeline/job template to use, and the Docker = no behavior, **read
`references/stack-matrix.md`** at this point. It is a lookup table — consult it
once during generation; do not load it before the user has confirmed.

### `pyproject.toml` spec

UV-compatible. Include `[project]` (name = `{{project_name}}`, requires-python
`>=3.11`, base deps `pydantic>=2`, `pyyaml`), `[project.optional-dependencies]`
with a `dev` group (`ruff`, `mypy`, `pytest`, `pytest-mock`, `moto[s3]`,
`pre-commit`, `types-pyyaml`), `[tool.ruff]` (line-length 100, select E/F/I/UP/B),
`[tool.ruff.format]`, `[tool.mypy]` (strict, `python_version = "3.11"`),
`[tool.pytest.ini_options]` (testpaths `tests`, markers for `integration`).
Install `lib/` as an editable local package via
`[tool.setuptools.packages.find]` including `lib*`. Append stack deps from the
mapping above.

### `.env.example` spec

```
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
AWS_REGION=us-east-1
S3_BUCKET=
ENV=dev
# Add stack-specific lines: CLICKHOUSE_HOST=, SNOWFLAKE_ACCOUNT=, etc.
```

### `CLAUDE.md` spec

Must include: project purpose + chosen stack (filled from answers); the
`pipelines/` vs `jobs/` split; the three allowed domain subdirs and their
meaning; the naming conventions for pipelines/jobs/lambdas/step functions; the
infra boundary rule; and a **Forbidden patterns** section: no IaC in this repo,
no hardcoded secrets, no pip/poetry, no flake8/black.

### `config/{dev,staging,prod}.yaml` spec

Skeleton YAML with commented placeholders for connection details, parallelism
settings, and schedule intervals. Same shape across the three, env name filled.

### `lib/utils/logger.py` and `lib/utils/config.py`

Do **not** write these by hand and do not read them into context. Copy them
verbatim from `references/lib-templates/logger.py` and
`references/lib-templates/config.py` into `lib/utils/`, then replace the
`{{project_name}}` placeholder in each docstring. They are final, mypy-strict
clean, and need no per-project changes beyond that substitution.

### `tests/conftest.py` spec

Base fixtures: `env_setup` (sets `ENV=dev`), `mock_s3` (only if S3 is in the
stack; uses `moto`), and a `tmp_path` usage example.

### CI / deploy

`ci.yml` runs on PR: checkout, install UV, `uv sync`, ruff, mypy, pytest unit
tests. `deploy.yml` runs on merge to `main`: AWS auth via **OIDC** (no
long-lived keys); if Docker selected, build image and push to ECR.

## Step 4 — Next Steps checklist

After generating everything, print:

```
Next steps:
  1. cd {{project_name}} && git init
  2. uv sync --extra dev           # install deps (incl. pre-commit) + editable lib/
  3. uv run pre-commit install     # enable hooks (uv run resolves the binary)
  4. cp .env.example .env          # then fill in real values
  5. task test                     # run the unit suite
```

Note: `pre-commit` is in the `dev` dependency group, so step 2 installs it.
Always invoke it as `uv run pre-commit ...` so it resolves inside the project
environment regardless of the shell's PATH.
