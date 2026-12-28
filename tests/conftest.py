"""Shared pytest fixtures using isolated temporary directories and small deterministic datasets."""

from __future__ import annotations

from pathlib import Path
import pytest

from src.common.config import load_pipeline_config
from src.ingestion.data_generator import generate_synthetic_dataset
from src.storage.data_lake import LocalS3Lake


@pytest.fixture()
def tmp_cfg() -> dict:
    return load_pipeline_config()


@pytest.fixture()
def tmp_lake(tmp_path: Path, tmp_cfg: dict) -> LocalS3Lake:
    return LocalS3Lake(root=tmp_path / "data_lake", config=tmp_cfg)


@pytest.fixture()
def small_incoming(tmp_path: Path, tmp_cfg: dict) -> Path:
    incoming = tmp_path / "incoming"
    generate_synthetic_dataset(
        output_dir=incoming,
        config=tmp_cfg,
        include_imperfections=True,
        scale_override={
            "orders": 400,
            "payments": 380,
            "inventory_events": 150,
            "delivery_events": 300,
            "customers": 60,
            "products": 15,
            "stream_events": 250,
        },
    )
    return incoming
