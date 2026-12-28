"""Member 5: Durable SQLite + JSON pipeline run tracker and execution metrics store."""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class RunTracker:
    """Persists pipeline run state, stage checkpoints, retry counts, and DQ metrics for safe resume."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pipeline_runs (
                    run_id TEXT PRIMARY KEY,
                    start_time TEXT NOT NULL,
                    end_time TEXT,
                    overall_status TEXT NOT NULL,
                    runtime_seconds REAL DEFAULT 0.0,
                    input_count INTEGER DEFAULT 0,
                    accepted_count INTEGER DEFAULT 0,
                    rejected_count INTEGER DEFAULT 0,
                    duplicate_count INTEGER DEFAULT 0,
                    retry_count INTEGER DEFAULT 0,
                    failed_stage TEXT,
                    error_summary TEXT,
                    is_resumed INTEGER DEFAULT 0,
                    context_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS stage_executions (
                    run_id TEXT NOT NULL,
                    stage_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER DEFAULT 1,
                    start_time TEXT NOT NULL,
                    end_time TEXT,
                    runtime_seconds REAL DEFAULT 0.0,
                    error_category TEXT,
                    error_message TEXT,
                    output_json TEXT,
                    PRIMARY KEY (run_id, stage_name)
                )
                """
            )
            conn.commit()

    def start_run(self, run_id: str, is_resumed: bool = False) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            existing = conn.execute("SELECT run_id FROM pipeline_runs WHERE run_id = ?", (run_id,)).fetchone()
            if existing:
                conn.execute(
                    "UPDATE pipeline_runs SET overall_status = 'RUNNING', is_resumed = ?, failed_stage = NULL, error_summary = NULL WHERE run_id = ?",
                    (1 if is_resumed else 0, run_id),
                )
            else:
                conn.execute(
                    "INSERT INTO pipeline_runs (run_id, start_time, overall_status, is_resumed) VALUES (?, ?, 'RUNNING', ?)",
                    (run_id, now, 1 if is_resumed else 0),
                )
            conn.commit()

    def get_completed_stages(self, run_id: str) -> dict[str, dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT stage_name, output_json FROM stage_executions WHERE run_id = ? AND status = 'SUCCEEDED'",
                (run_id,),
            ).fetchall()
        out: dict[str, dict[str, Any]] = {}
        for r in rows:
            out[str(r["stage_name"])] = json.loads(r["output_json"] or "{}")
        return out

    def record_stage(
        self,
        run_id: str,
        stage_name: str,
        status: str,
        attempts: int,
        start_time: str,
        end_time: str,
        runtime_seconds: float,
        output: dict[str, Any] | None = None,
        error_category: str | None = None,
        error_message: str | None = None,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO stage_executions (
                    run_id, stage_name, status, attempts, start_time, end_time,
                    runtime_seconds, error_category, error_message, output_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, stage_name) DO UPDATE SET
                    status = excluded.status,
                    attempts = excluded.attempts,
                    start_time = excluded.start_time,
                    end_time = excluded.end_time,
                    runtime_seconds = excluded.runtime_seconds,
                    error_category = excluded.error_category,
                    error_message = excluded.error_message,
                    output_json = excluded.output_json
                """,
                (
                    run_id,
                    stage_name,
                    status,
                    attempts,
                    start_time,
                    end_time,
                    round(runtime_seconds, 4),
                    error_category,
                    error_message,
                    json.dumps(output or {}, default=str),
                ),
            )
            conn.commit()

    def finish_run(
        self,
        run_id: str,
        overall_status: str,
        runtime_seconds: float,
        input_count: int = 0,
        accepted_count: int = 0,
        rejected_count: int = 0,
        duplicate_count: int = 0,
        retry_count: int = 0,
        failed_stage: str | None = None,
        error_summary: str | None = None,
        context: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE pipeline_runs SET
                    end_time = ?,
                    overall_status = ?,
                    runtime_seconds = ?,
                    input_count = ?,
                    accepted_count = ?,
                    rejected_count = ?,
                    duplicate_count = ?,
                    retry_count = ?,
                    failed_stage = ?,
                    error_summary = ?,
                    context_json = ?
                WHERE run_id = ?
                """,
                (
                    now,
                    overall_status,
                    round(runtime_seconds, 4),
                    input_count,
                    accepted_count,
                    rejected_count,
                    duplicate_count,
                    retry_count,
                    failed_stage,
                    error_summary,
                    json.dumps(context or {}, default=str),
                    run_id,
                ),
            )
            conn.commit()
        return self.get_run_report(run_id)

    def get_run_report(self, run_id: str) -> dict[str, Any]:
        with self._connect() as conn:
            run = conn.execute("SELECT * FROM pipeline_runs WHERE run_id = ?", (run_id,)).fetchone()
            stages = conn.execute(
                "SELECT stage_name, status, attempts, start_time, end_time, runtime_seconds, error_category, error_message "
                "FROM stage_executions WHERE run_id = ? ORDER BY rowid ASC",
                (run_id,),
            ).fetchall()
        if not run:
            return {}
        return {
            "run_id": run["run_id"],
            "start_time": run["start_time"],
            "end_time": run["end_time"],
            "overall_status": run["overall_status"],
            "is_resumed": bool(run["is_resumed"]),
            "runtime_seconds": float(run["runtime_seconds"]),
            "input_count": int(run["input_count"]),
            "accepted_count": int(run["accepted_count"]),
            "rejected_count": int(run["rejected_count"]),
            "duplicate_count": int(run["duplicate_count"]),
            "retry_count": int(run["retry_count"]),
            "failed_stage": run["failed_stage"],
            "error_summary": run["error_summary"],
            "stages": [dict(s) for s in stages],
        }

    def list_runs(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM pipeline_runs ORDER BY start_time DESC").fetchall()
        return [dict(r) for r in rows]
