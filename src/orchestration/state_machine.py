"""Member 5: Local Step Functions-equivalent orchestration engine (no Step Functions Local needed).

Executes the exact DAG:
  Generate Run ID -> Preflight Validation -> Batch Ingestion (M2) -> Stream Ingestion (M2)
  -> Verify Raw S3 -> PySpark/Local ETL (M3) -> Data Quality Gate (M5)
  -> Glue Catalog (M4) -> Athena SQL Queries (M4) -> Analytics Validation (M5)
  -> Record Metrics -> Generate Final Report -> SUCCESS
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from src.analytics.athena_queries import run_athena_queries
from src.analytics.glue_catalog import register_glue_catalog
from src.analytics.monitoring import evaluate_cloudwatch_alarms
from src.analytics.report_generator import generate_analytics_artifacts
from src.common.aws_check import check_aws_readiness
from src.common.config import load_pipeline_config
from src.common.logging_utils import get_logger, log_event
from src.etl.transformer import run_local_etl
from src.ingestion.batch_ingestion import BATCH_SOURCE_FILES, ingest_batch_files
from src.ingestion.ingestion_ledger import IngestionLedger
from src.ingestion.stream_ingestion import ingest_stream_events
from src.orchestration.failure_classifier import QualityGateError, TransientStageError, classify_failure
from src.orchestration.quality_gates import (
    run_post_analytics_validation_gate,
    run_pre_analytics_quality_gate,
)
from src.orchestration.run_tracker import RunTracker
from src.storage.data_lake import LocalS3Lake
from src.storage.security_audit import run_security_audit

logger = get_logger("metromart.orchestrator")


def generate_run_id(prefix: str = "mm") -> str:
    return f"{prefix}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"


class MetroMartPipelineOrchestrator:
    """Sequential stage orchestrator with retry/backoff, catch handlers, quality gates & safe resume."""

    STAGE_ORDER = [
        "preflight_validation",
        "batch_ingestion",
        "stream_ingestion",
        "verify_raw_s3",
        "etl_transform",
        "data_quality_gate",
        "glue_catalog",
        "athena_queries",
        "analytics_validation",
        "record_metrics",
        "final_report",
    ]

    def __init__(
        self,
        lake: LocalS3Lake,
        config: dict[str, Any] | None = None,
        max_retries: int | None = None,
        backoff_seconds: float | None = None,
    ) -> None:
        self.lake = lake
        self.config = config or load_pipeline_config()
        mcfg = self.config.get("monitoring", {})
        self.max_retries = int(mcfg.get("max_retries", 2)) if max_retries is None else max_retries
        self.backoff_seconds = float(mcfg.get("retry_backoff_seconds", 0.2)) if backoff_seconds is None else backoff_seconds
        self.ledger = IngestionLedger(lake.root / lake.zones["metadata"] / "ingestion_ledger.db")
        self.tracker = RunTracker(lake.root / lake.zones["metadata"] / "pipeline_runs.db")

    def _run_with_retry(
        self,
        run_id: str,
        stage_name: str,
        fn: Callable[[], dict[str, Any]],
        inject_hook: Callable[[str, int], None] | None = None,
    ) -> tuple[dict[str, Any], int]:
        attempt = 0
        retries_used = 0
        stage_start_iso = datetime.now(timezone.utc).isoformat()
        t0 = time.perf_counter()

        while True:
            attempt += 1
            try:
                if inject_hook is not None:
                    inject_hook(stage_name, attempt)
                output = fn()
                elapsed = time.perf_counter() - t0
                end_iso = datetime.now(timezone.utc).isoformat()
                self.tracker.record_stage(
                    run_id=run_id,
                    stage_name=stage_name,
                    status="SUCCEEDED",
                    attempts=attempt,
                    start_time=stage_start_iso,
                    end_time=end_iso,
                    runtime_seconds=elapsed,
                    output=output,
                )
                log_event(
                    logger,
                    20,
                    f"Stage succeeded: {stage_name}",
                    run_id=run_id,
                    stage=stage_name,
                    attempts=attempt,
                    duration_seconds=round(elapsed, 4),
                )
                return output, retries_used
            except Exception as exc:
                info = classify_failure(exc)
                log_event(
                    logger,
                    40,
                    f"Stage failed: {stage_name}",
                    run_id=run_id,
                    stage=stage_name,
                    attempt=attempt,
                    category=info["category"],
                    retryable=info["retryable"],
                    error=info["message"],
                )
                if info["retryable"] and retries_used < self.max_retries:
                    retries_used += 1
                    sleep_s = self.backoff_seconds * (2 ** (retries_used - 1))
                    if sleep_s > 0:
                        time.sleep(sleep_s)
                    continue

                elapsed = time.perf_counter() - t0
                end_iso = datetime.now(timezone.utc).isoformat()
                self.tracker.record_stage(
                    run_id=run_id,
                    stage_name=stage_name,
                    status="FAILED",
                    attempts=attempt,
                    start_time=stage_start_iso,
                    end_time=end_iso,
                    runtime_seconds=elapsed,
                    error_category=info["category"],
                    error_message=f"{info['error_type']}: {info['message']}",
                )
                raise

    def run(
        self,
        incoming_dir: Path,
        run_id: str | None = None,
        resume: bool = False,
        fail_at_stage: str | None = None,
        inject_hook: Callable[[str, int], None] | None = None,
        report_output_dir: Path | None = None,
        ingest_date: str | None = None,
        skip_security_check: bool = False,
        batch_sources: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        run_id = run_id or generate_run_id()
        date_part = ingest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        t_run = time.perf_counter()

        completed_prev = self.tracker.get_completed_stages(run_id) if resume else {}
        self.tracker.start_run(run_id=run_id, is_resumed=bool(resume and completed_prev))

        state: dict[str, Any] = {"run_id": run_id, "ingest_date": date_part}
        total_retries = 0
        failed_stage: str | None = None
        error_summary: str | None = None

        # Combined fault-injection hook
        def _hook(stage_name: str, attempt: int) -> None:
            if fail_at_stage and stage_name == fail_at_stage:
                raise RuntimeError(f"Injected partial failure at stage '{stage_name}' (attempt {attempt}).")
            if inject_hook is not None:
                inject_hook(stage_name, attempt)

        # Stage definitions
        def s_preflight() -> dict[str, Any]:
            aws_info = check_aws_readiness()
            sec = {"status": "SKIPPED"} if skip_security_check else run_security_audit(self.lake)
            if not skip_security_check and sec["status"] != "PASS":
                raise PermissionError("Preflight IAM/security audit failed.")
            src_map = batch_sources or BATCH_SOURCE_FILES
            missing = [f for f in src_map.values() if not (incoming_dir / f).exists()]
            stream_p = incoming_dir / "stream_events.json"
            if not stream_p.exists():
                missing.append("stream_events.json")
            if missing:
                raise FileNotFoundError(f"Missing required incoming source files: {missing}")
            return {
                "aws_mode": aws_info["mode"],
                "security_audit_status": sec["status"],
                "incoming_dir": str(incoming_dir),
                "files_verified": list(src_map.values()) + ["stream_events.json"],
            }

        def s_batch() -> dict[str, Any]:
            return ingest_batch_files(
                lake=self.lake,
                incoming_dir=incoming_dir,
                run_id=run_id,
                ledger=self.ledger,
                sources=batch_sources,
                ingest_date=date_part,
            )

        def s_stream() -> dict[str, Any]:
            return ingest_stream_events(
                lake=self.lake,
                stream_file=incoming_dir / "stream_events.json",
                run_id=run_id,
                ledger=self.ledger,
                ingest_date=date_part,
                lookback_days=int(self.config["dataset"]["late_event_lookback_days"]),
            )

        def s_verify_raw() -> dict[str, Any]:
            raw_objects = self.lake.list_objects(prefix=f"{self.lake.zones['raw']}/", role="transformation")
            if not raw_objects:
                raise FileNotFoundError("No objects present in raw/ zone after ingestion.")
            return {
                "raw_object_count": len(raw_objects),
                "raw_total_bytes": sum(o["size_bytes"] for o in raw_objects),
            }

        def s_etl() -> dict[str, Any]:
            return run_local_etl(
                lake=self.lake,
                run_id=run_id,
                ledger=self.ledger,
                config=self.config,
                ingest_date=date_part,
            )

        def s_dq_gate() -> dict[str, Any]:
            gate = run_pre_analytics_quality_gate(
                lake=self.lake,
                run_id=run_id,
                dq_report=state.get("etl_transform"),
            )
            if not gate["passed"]:
                raise QualityGateError(f"Pre-analytics quality gate failed: {json.dumps(gate['checks'])}")
            return gate

        def s_catalog() -> dict[str, Any]:
            return register_glue_catalog(lake=self.lake, run_id=run_id, config=self.config)

        def s_athena() -> dict[str, Any]:
            return run_athena_queries(lake=self.lake, run_id=run_id)

        def s_analytics_val() -> dict[str, Any]:
            gate = run_post_analytics_validation_gate(
                catalog=state["glue_catalog"],
                analytics_summary=state["athena_queries"],
                run_id=run_id,
            )
            if not gate["passed"]:
                raise QualityGateError(f"Post-analytics validation gate failed: {json.dumps(gate['checks'])}")
            return gate

        def s_metrics() -> dict[str, Any]:
            dq_rep = state.get("etl_transform") or {}
            b_lat = float(state.get("batch_ingestion", {}).get("duration_seconds", 0.0))
            s_lat = float(state.get("stream_ingestion", {}).get("duration_seconds", 0.0))
            return evaluate_cloudwatch_alarms(
                lake=self.lake,
                run_id=run_id,
                dq_report=dq_rep,
                ingestion_latency_seconds=b_lat + s_lat,
                freshness_lag_minutes=0.0,
                run_success=True,
                config=self.config,
            )

        def s_report() -> dict[str, Any]:
            out_dir = report_output_dir or (self.lake.root / self.lake.zones["analytics"] / "reports")
            return generate_analytics_artifacts(
                analytics_summary=state["athena_queries"],
                dq_report=state["etl_transform"],
                cw_metrics=state["record_metrics"],
                output_dir=out_dir,
            )

        stage_fns: list[tuple[str, Callable[[], dict[str, Any]]]] = [
            ("preflight_validation", s_preflight),
            ("batch_ingestion", s_batch),
            ("stream_ingestion", s_stream),
            ("verify_raw_s3", s_verify_raw),
            ("etl_transform", s_etl),
            ("data_quality_gate", s_dq_gate),
            ("glue_catalog", s_catalog),
            ("athena_queries", s_athena),
            ("analytics_validation", s_analytics_val),
            ("record_metrics", s_metrics),
            ("final_report", s_report),
        ]

        try:
            for stage_name, fn in stage_fns:
                if resume and stage_name in completed_prev:
                    state[stage_name] = completed_prev[stage_name]
                    log_event(logger, 20, f"Skipping completed stage on resume: {stage_name}", run_id=run_id)
                    continue
                out, r_used = self._run_with_retry(run_id, stage_name, fn, inject_hook=_hook)
                state[stage_name] = out
                total_retries += r_used

            overall_status = "RECOVERED_SUCCEEDED" if (resume and completed_prev) else "SUCCEEDED"
        except Exception as exc:
            failed_info = classify_failure(exc)
            failed_stage = next(
                (
                    s["stage_name"]
                    for s in reversed(self.tracker.get_run_report(run_id).get("stages", []))
                    if s["status"] == "FAILED"
                ),
                "unknown",
            )
            error_summary = f"[{failed_info['category']}] {failed_info['error_type']}: {failed_info['message']}"
            overall_status = "FAILED"
            # Emit failure metric so CloudWatch failure alarm fires authentically
            try:
                evaluate_cloudwatch_alarms(
                    lake=self.lake,
                    run_id=run_id,
                    dq_report=state.get("etl_transform") or {"totals": {}},
                    ingestion_latency_seconds=float(state.get("batch_ingestion", {}).get("duration_seconds", 0.0)),
                    run_success=False,
                    config=self.config,
                )
            except Exception:
                pass

        dq_totals = (state.get("etl_transform") or {}).get("totals", {})
        run_report = self.tracker.finish_run(
            run_id=run_id,
            overall_status=overall_status,
            runtime_seconds=time.perf_counter() - t_run,
            input_count=int(dq_totals.get("input_records", 0)),
            accepted_count=int(dq_totals.get("accepted_records", 0)),
            rejected_count=int(dq_totals.get("rejected_records", 0)),
            duplicate_count=int(dq_totals.get("duplicate_records", 0)),
            retry_count=total_retries,
            failed_stage=failed_stage,
            error_summary=error_summary,
            context={
                "skipped_on_resume": list(completed_prev.keys()),
                "kpis": (state.get("athena_queries") or {}).get("kpis", {}),
                "quality_gate_passed": (state.get("data_quality_gate") or {}).get("passed", False),
                "analytics_validation_passed": (state.get("analytics_validation") or {}).get("passed", False),
                "final_report": state.get("final_report", {}),
            },
        )

        # Write execution report JSON to lake metadata
        run_report["stage_outputs_summary"] = {
            "batch_landed": (state.get("batch_ingestion") or {}).get("landed_files"),
            "batch_duplicates": (state.get("batch_ingestion") or {}).get("duplicate_files"),
            "batch_quarantined": (state.get("batch_ingestion") or {}).get("quarantined_files"),
            "stream_accepted": (state.get("stream_ingestion") or {}).get("accepted_records"),
            "stream_duplicates": (state.get("stream_ingestion") or {}).get("duplicate_records"),
            "stream_quarantined": (state.get("stream_ingestion") or {}).get("quarantined_records"),
            "stream_late_events": (state.get("stream_ingestion") or {}).get("late_events"),
            "glue_registered_tables": (state.get("glue_catalog") or {}).get("registered_count"),
            "athena_query_count": (state.get("athena_queries") or {}).get("query_count"),
            "kpis": (state.get("athena_queries") or {}).get("kpis", {}),
            "cost_optimization": (state.get("athena_queries") or {}).get("cost_optimization", {}),
            "cloudwatch_any_alarm_firing": (state.get("record_metrics") or {}).get("any_alarm_firing"),
            "pre_analytics_gate": state.get("data_quality_gate"),
            "post_analytics_gate": state.get("analytics_validation"),
        }
        exec_key = f"{self.lake.zones['metadata']}/executions/{run_id}_report.json"
        exec_path = self.lake.root / Path(exec_key)
        exec_path.parent.mkdir(parents=True, exist_ok=True)
        exec_path.write_text(json.dumps(run_report, indent=2, default=str), encoding="utf-8")
        return run_report
