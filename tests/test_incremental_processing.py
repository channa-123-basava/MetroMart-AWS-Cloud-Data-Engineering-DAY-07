from src.incremental_processor import IngestionLedger, compute_checksum


def test_ledger_avoids_duplicate_file_delivery(tmp_path):
    source = tmp_path / "source.csv"
    source.write_text("a,b\n1,2\n", encoding="utf-8")
    ledger = IngestionLedger(tmp_path / "ledger.csv")
    checksum = compute_checksum(source)
    ledger.record_processing(source, "run-1")
    ledger.mark_completed(checksum, "run-1")
    assert ledger.is_completed(checksum)
    assert ledger.status_for(checksum) == "completed"


def test_failed_file_can_be_retried(tmp_path):
    source = tmp_path / "source.csv"
    source.write_text("a,b\n1,2\n", encoding="utf-8")
    ledger = IngestionLedger(tmp_path / "ledger.csv")
    checksum = compute_checksum(source)
    ledger.record_processing(source, "run-1")
    ledger.mark_failed(checksum, "run-1")
    assert not ledger.is_completed(checksum)
    assert ledger.status_for(checksum) == "failed"

