"""Durable SQLite ingestion ledger for checksums, event IDs, processing states, and watermarks."""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class IngestionLedger:
    """Tracks every ingested file checksum, processed event ID, and source watermark."""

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
                CREATE TABLE IF NOT EXISTS file_ledger (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source TEXT NOT NULL,
                    file_name TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    raw_key TEXT,
                    run_id TEXT NOT NULL,
                    row_count INTEGER DEFAULT 0,
                    status TEXT NOT NULL,
                    schema_status TEXT,
                    is_duplicate_delivery INTEGER DEFAULT 0,
                    arrival_time TEXT NOT NULL,
                    updated_time TEXT NOT NULL,
                    metadata_json TEXT
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_file_ledger_src_hash ON file_ledger(source, sha256)"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS seen_events (
                    source TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    first_seen_run_id TEXT NOT NULL,
                    event_time TEXT,
                    first_ingestion_time TEXT NOT NULL,
                    PRIMARY KEY (source, event_id)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS watermarks (
                    source TEXT PRIMARY KEY,
                    high_watermark TEXT NOT NULL,
                    updated_run_id TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.commit()

    def has_file_checksum(self, source: str, sha256: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM file_ledger WHERE source = ? AND sha256 = ? AND status IN ('LANDED', 'PROCESSED') LIMIT 1",
                (source, sha256),
            ).fetchone()
            return row is not None

    def record_file(
        self,
        source: str,
        file_name: str,
        sha256: str,
        raw_key: str | None,
        run_id: str,
        row_count: int,
        status: str,
        schema_status: str = "CONFORMANT",
        is_duplicate_delivery: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> int:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO file_ledger (
                    source, file_name, sha256, raw_key, run_id, row_count,
                    status, schema_status, is_duplicate_delivery, arrival_time, updated_time, metadata_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    source,
                    file_name,
                    sha256,
                    raw_key,
                    run_id,
                    row_count,
                    status,
                    schema_status,
                    1 if is_duplicate_delivery else 0,
                    now,
                    now,
                    json.dumps(metadata or {}),
                ),
            )
            conn.commit()
            return int(cur.lastrowid)

    def mark_files_processed(self, source: str, run_id: str | None = None, status: str = "PROCESSED") -> int:
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            if run_id:
                cur = conn.execute(
                    "UPDATE file_ledger SET status = ?, updated_time = ? WHERE source = ? AND run_id = ? AND status = 'LANDED'",
                    (status, now, source, run_id),
                )
            else:
                cur = conn.execute(
                    "UPDATE file_ledger SET status = ?, updated_time = ? WHERE source = ? AND status = 'LANDED'",
                    (status, now, source),
                )
            conn.commit()
            return cur.rowcount

    def get_files_by_status(self, source: str | None = None, statuses: tuple[str, ...] = ("LANDED",)) -> list[dict[str, Any]]:
        placeholders = ",".join("?" for _ in statuses)
        query = f"SELECT * FROM file_ledger WHERE status IN ({placeholders})"
        params: list[Any] = list(statuses)
        if source:
            query += " AND source = ?"
            params.append(source)
        query += " ORDER BY id ASC"
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
            return [dict(r) for r in rows]

    def all_file_entries(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM file_ledger ORDER BY id ASC").fetchall()
            return [dict(r) for r in rows]

    def check_and_register_event(
        self,
        source: str,
        event_id: str,
        run_id: str,
        event_time: str | None,
        ingestion_time: str,
    ) -> bool:
        """Returns True if event_id is NEW (inserted), False if duplicate."""
        with self._connect() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO seen_events (source, event_id, first_seen_run_id, event_time, first_ingestion_time)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (source, event_id, run_id, event_time, ingestion_time),
                )
                conn.commit()
                return True
            except sqlite3.IntegrityError:
                return False

    def register_events_batch(
        self,
        source: str,
        events: list[tuple[str, str, str | None, str]],
    ) -> set[str]:
        """Atomically checks and inserts multiple (event_id, run_id, event_time, ingestion_time).

        Returns the set of event_ids that were NEWLY inserted (not duplicates).
        """
        if not events:
            return set()
        new_ids: set[str] = set()
        with self._connect() as conn:
            existing_rows = conn.execute(
                "SELECT event_id FROM seen_events WHERE source = ?", (source,)
            ).fetchall()
            existing = {str(r["event_id"]) for r in existing_rows}
            to_insert: list[tuple[str, str, str, str | None, str]] = []
            for event_id, run_id, event_time, ingestion_time in events:
                if event_id in existing or event_id in new_ids:
                    continue
                new_ids.add(event_id)
                to_insert.append((source, event_id, run_id, event_time, ingestion_time))
            if to_insert:
                conn.executemany(
                    """
                    INSERT OR IGNORE INTO seen_events
                        (source, event_id, first_seen_run_id, event_time, first_ingestion_time)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    to_insert,
                )
                conn.commit()
        return new_ids

    def get_seen_event_ids(self, source: str) -> set[str]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT event_id FROM seen_events WHERE source = ?", (source,)
            ).fetchall()
            return {str(r["event_id"]) for r in rows}

    def get_watermark(self, source: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT high_watermark FROM watermarks WHERE source = ?", (source,)
            ).fetchone()
            return str(row["high_watermark"]) if row else None

    def update_watermark(self, source: str, candidate_iso: str, run_id: str) -> str:
        existing = self.get_watermark(source)
        new_wm = candidate_iso if (existing is None or candidate_iso > existing) else existing
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO watermarks (source, high_watermark, updated_run_id, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(source) DO UPDATE SET
                    high_watermark = excluded.high_watermark,
                    updated_run_id = excluded.updated_run_id,
                    updated_at = excluded.updated_at
                """,
                (source, new_wm, run_id, now),
            )
            conn.commit()
        return new_wm

    def get_all_watermarks(self) -> dict[str, str]:
        with self._connect() as conn:
            rows = conn.execute("SELECT source, high_watermark FROM watermarks").fetchall()
            return {str(r["source"]): str(r["high_watermark"]) for r in rows}

    def export_summary(self) -> dict[str, Any]:
        entries = self.all_file_entries()
        with self._connect() as conn:
            seen_cnt = conn.execute("SELECT COUNT(*) AS c FROM seen_events").fetchone()["c"]
        return {
            "total_file_entries": len(entries),
            "duplicate_deliveries": sum(1 for e in entries if e["is_duplicate_delivery"]),
            "quarantined_files": sum(1 for e in entries if e["status"] == "QUARANTINED_SCHEMA_DRIFT"),
            "seen_stream_event_ids": int(seen_cnt),
            "watermarks": self.get_all_watermarks(),
            "entries": entries,
        }
