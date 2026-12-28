"""Unit tests for Member 5: Step Functions ASL, failure classifier, retries, quality gates & recovery."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.common.config import REPO_ROOT
from src.ingestion.contracts import SchemaDriftError
from src.orchestration.failure_classifier import QualityGateError, TransientStageError, classify_failure
from src.orchestration.lambda_handlers import failure_classifier_handler, generate_run_id_handler
from src.orchestration.quality_gates import run_pre_analytics_quality_gate
from src.orchestration.state_machine import MetroMartPipelineOrchestrator
from src.storage.data_lake import LocalS3Lake
from src.storage.iam_simulator import PermissionDeniedError


def test_step_functions_asl_json_is_valid_and_complete() -> None:
    asl_path = REPO_ROOT / "infra" / "step_functions" / "metromart_pipeline.asl.json"
    asl = json.loads(asl_path.read_text(encoding="utf-8"))
    assert "StartAt" in asl and "States" in asl
    states = asl["States"]
    assert asl["StartAt"] in states
    required_states = [
        "GenerateRunId",
        "PreflightValidation",
        "BatchIngestion",
        "StreamIngestion",
        "VerifyRawS3Data",
        "GluePySparkTransform",
        "DataQualityGate",
        "EvaluateQualityGate",
        "UpdateGlueCatalog",
        "RunAthenaQueries",
        "AnalyticsValidation",
        "RecordCloudWatchMetrics",
        "GenerateFinalReport",
        "ClassifyAndHandleFailure",
    ]
    for s in required_states:
        assert s in states
    # Verify Catch handlers point to existing states
    for name, st in states.items():
        if "Next" in st:
            assert st["Next"] in states
        for c in st.get("Catch", []):
            assert c["Next"] in states


def test_failure_classifier_taxonomy() -> None:
    assert classify_failure(TransientStageError("timeout"))["retryable"] is True
    assert classify_failure(ConnectionError("reset"))["retryable"] is True
    assert classify_failure(PermissionDeniedError("denied"))["retryable"] is False
    assert classify_failure(SchemaDriftError("drift"))["category"] == "SCHEMA_DRIFT"
    assert classify_failure(QualityGateError("dq"))["category"] == "DATA_QUALITY_GATE"


def test_orchestrator_retries_transient_error_and_succeeds(
    tmp_lake: LocalS3Lake, small_incoming: Path, tmp_cfg: dict
) -> None:
    orch = MetroMartPipelineOrchestrator(lake=tmp_lake, config=tmp_cfg, max_retries=2, backoff_seconds=0.01)
    calls = {"etl": 0}

    def flaky_hook(stage_name: str, attempt: int) -> None:
        if stage_name == "etl_transform":
            calls["etl"] += 1
            if attempt == 1:
                raise TransientStageError("Simulated transient Spark/Glue throttling")

    rep = orch.run(incoming_dir=small_incoming, run_id="retry_test_1", inject_hook=flaky_hook)
    assert rep["overall_status"] == "SUCCEEDED"
    assert rep["retry_count"] == 1
    assert calls["etl"] == 2
    etl_stage = next(s for s in rep["stages"] if s["stage_name"] == "etl_transform")
    assert etl_stage["attempts"] == 2


def test_quality_gate_fails_when_curated_outputs_missing(tmp_lake: LocalS3Lake) -> None:
    gate = run_pre_analytics_quality_gate(tmp_lake, run_id="missing_run")
    assert gate["passed"] is False
    assert gate["checks"]["curated_outputs_exist"]["passed"] is False


def test_lambda_adapters_smoke() -> None:
    out = generate_run_id_handler({}, None)
    assert out["run_id"].startswith("mm_")
    f_out = failure_classifier_handler(
        {"run_context": {"Payload": out}, "error": {"Error": "States.TaskFailed", "Cause": "boom"}}, None
    )
    assert f_out["run_id"] == out["run_id"]
    assert "classification" in f_out
