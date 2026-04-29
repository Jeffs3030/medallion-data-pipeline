"""Configuration loading and validation."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class SourceConfig:
    jdbc_url: str
    driver: str
    user: str
    password_secret_scope: str
    password_secret_key: str
    ingestion_job_table: str


@dataclass(frozen=True)
class TargetConfig:
    default_schema: str
    bronze_suffix: str
    silver_suffix: str
    gold_suffix: str


@dataclass(frozen=True)
class AppConfig:
    id: str
    version: int
    source_name: str


@dataclass(frozen=True)
class RuntimeConfig:
    notebook_timeout_seconds: int
    write_mode: str


@dataclass(frozen=True)
class PipelineConfig:
    environment: str
    source: SourceConfig
    target: TargetConfig
    app: AppConfig
    runtime: RuntimeConfig


def load_config(path: str | Path) -> PipelineConfig:
    """Load pipeline configuration from a YAML file."""
    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as file:
        raw: dict[str, Any] = yaml.safe_load(file)

    return PipelineConfig(
        environment=raw["environment"],
        source=SourceConfig(**raw["source"]),
        target=TargetConfig(**raw["target"]),
        app=AppConfig(**raw["app"]),
        runtime=RuntimeConfig(**raw["runtime"]),
    )
