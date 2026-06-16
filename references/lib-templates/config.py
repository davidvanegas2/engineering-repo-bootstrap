"""Environment-aware config loading for {{project_name}}."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel

_CONFIG_DIR = Path(__file__).resolve().parents[2] / "config"


class AppConfig(BaseModel):
    """Typed application configuration."""

    env: str
    parallelism: int = 1
    schedule_interval: str | None = None
    connections: dict[str, Any] = {}


def load_config(env: str | None = None) -> AppConfig:
    """Load config/{env}.yaml, selecting env from the ENV var when unset."""
    resolved = env or os.environ.get("ENV", "dev")
    path = _CONFIG_DIR / f"{resolved}.yaml"
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")
    with path.open("r", encoding="utf-8") as handle:
        raw: dict[str, Any] = yaml.safe_load(handle) or {}
    raw.setdefault("env", resolved)
    return AppConfig(**raw)
