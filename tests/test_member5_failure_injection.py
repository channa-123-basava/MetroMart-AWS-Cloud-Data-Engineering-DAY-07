"""Pytest suite executing all 6 mandatory Member 5 failure-injection scenarios."""

from __future__ import annotations

from pathlib import Path

from scripts import run_failure_injection_tests as fi


def test_fi01_duplicate_delivery(tmp_path: Path, tmp_cfg: dict) -> None:
    assert fi.test_01_duplicate_delivery(tmp_path, tmp_cfg)["passed"] is True


def test_fi02_late_arriving_event(tmp_path: Path, tmp_cfg: dict) -> None:
    assert fi.test_02_late_arriving_event(tmp_path, tmp_cfg)["passed"] is True


def test_fi03_schema_drift(tmp_path: Path, tmp_cfg: dict) -> None:
    assert fi.test_03_schema_drift(tmp_path, tmp_cfg)["passed"] is True


def test_fi04_partial_failure_and_recovery(tmp_path: Path, tmp_cfg: dict) -> None:
    assert fi.test_04_partial_failure_and_recovery(tmp_path, tmp_cfg)["passed"] is True


def test_fi05_permission_denial(tmp_path: Path, tmp_cfg: dict) -> None:
    assert fi.test_05_permission_denial(tmp_path, tmp_cfg)["passed"] is True


def test_fi06_bad_records(tmp_path: Path, tmp_cfg: dict) -> None:
    assert fi.test_06_bad_records(tmp_path, tmp_cfg)["passed"] is True
