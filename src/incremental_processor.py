import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path


def compute_checksum(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class IngestionLedger:
    FIELD_NAMES = [
        "source_filename",
        "file_size",
        "checksum",
        "ingestion_timestamp",
        "run_id",
        "processing_status",
    ]

    def __init__(self, ledger_path: Path):
        self.ledger_path = ledger_path
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)

    def _read_rows(self) -> list[dict[str, str]]:
        if not self.ledger_path.exists():
            return []
        with self.ledger_path.open("r", newline="", encoding="utf-8") as stream:
            return list(csv.DictReader(stream))

    def _write_rows(self, rows: list[dict[str, str]]) -> None:
        with self.ledger_path.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=self.FIELD_NAMES)
            writer.writeheader()
            writer.writerows(rows)

    def is_completed(self, checksum: str) -> bool:
        rows = self._read_rows()
        return any(
            row["checksum"] == checksum and row["processing_status"] == "completed"
            for row in rows
        )

    def record_processing(self, path: Path, run_id: str) -> None:
        rows = self._read_rows()
        rows.append(
            {
                "source_filename": path.name,
                "file_size": str(path.stat().st_size),
                "checksum": compute_checksum(path),
                "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                "run_id": run_id,
                "processing_status": "processing",
            }
        )
        self._write_rows(rows)

    def _set_status(self, checksum: str, run_id: str, status: str) -> None:
        rows = self._read_rows()
        for row in reversed(rows):
            if row["checksum"] == checksum and row["run_id"] == run_id:
                row["processing_status"] = status
                break
        self._write_rows(rows)

    def mark_completed(self, checksum: str, run_id: str) -> None:
        self._set_status(checksum, run_id, "completed")

    def mark_failed(self, checksum: str, run_id: str) -> None:
        self._set_status(checksum, run_id, "failed")

    def status_for(self, checksum: str) -> str | None:
        rows = self._read_rows()
        for row in reversed(rows):
            if row["checksum"] == checksum:
                return row["processing_status"]
        return None

