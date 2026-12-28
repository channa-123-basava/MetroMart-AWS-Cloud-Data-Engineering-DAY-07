"""YAML configuration and data contract loaders."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_PIPELINE_CONFIG = REPO_ROOT / "config" / "pipeline_config.yaml"
DEFAULT_CONTRACTS_CONFIG = REPO_ROOT / "config" / "data_contracts.yaml"


def load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    return data if isinstance(data, dict) else {}


def load_pipeline_config(path: Path | None = None) -> dict[str, Any]:
    return load_yaml(path or DEFAULT_PIPELINE_CONFIG)


def load_data_contracts(path: Path | None = None) -> dict[str, Any]:
    return load_yaml(path or DEFAULT_CONTRACTS_CONFIG)


def resolve_repo_path(relative_or_abs: str | Path) -> Path:
    p = Path(relative_or_abs)
    return p if p.is_absolute() else (REPO_ROOT / p).resolve()
