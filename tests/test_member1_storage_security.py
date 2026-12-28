"""Unit tests for Member 1: S3 data lake layout, immutability, versioning, IAM, and security audit."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.storage.data_lake import LocalS3Lake
from src.storage.iam_simulator import IAMPolicySimulator, PermissionDeniedError
from src.storage.security_audit import run_security_audit


def test_zone_layout_created(tmp_lake: LocalS3Lake) -> None:
    for prefix in tmp_lake.zones.values():
        assert (tmp_lake.root / prefix).is_dir()


def test_raw_zone_immutability_and_manifest(tmp_lake: LocalS3Lake) -> None:
    key = "raw/source=orders/ingest_date=2026-12-27/run_1/orders.csv"
    entry = tmp_lake.put_bytes(b"order_id\nORD-1\n", key=key, role="ingestion", source="orders", run_id="run_1")
    assert entry["encryption"] == "aws:kms"
    assert entry["public_access_blocked"] is True
    assert len(entry["sha256"]) == 64

    with pytest.raises(FileExistsError):
        tmp_lake.put_bytes(b"order_id\nORD-2\n", key=key, role="ingestion", source="orders", run_id="run_1")

    manifest = tmp_lake.read_manifest()
    assert len(manifest) == 1
    assert manifest[0]["key"] == key


def test_versioning_archives_non_raw_overwrites(tmp_lake: LocalS3Lake) -> None:
    key = "metadata/test_meta.json"
    tmp_lake.put_bytes(b'{"v": 1}', key=key, role="transformation", source="meta", run_id="r1")
    second = tmp_lake.put_bytes(b'{"v": 2}', key=key, role="transformation", source="meta", run_id="r2")
    assert second["previous_version_id"] is not None
    assert tmp_lake.get_bytes(key, role="transformation") == b'{"v": 2}'


def test_analytics_role_denied_write_to_raw_and_read_raw(tmp_lake: LocalS3Lake) -> None:
    key = "raw/source=orders/ingest_date=2026-12-27/test.csv"
    tmp_lake.put_bytes(b"a,b\n1,2\n", key=key, role="ingestion", source="orders", run_id="r1")

    with pytest.raises(PermissionDeniedError):
        tmp_lake.put_bytes(b"bad", key="raw/source=orders/ingest_date=2026-12-27/evil.csv", role="analytics_readonly")

    with pytest.raises(PermissionDeniedError):
        tmp_lake.get_bytes(key, role="analytics_readonly")

    with pytest.raises(PermissionDeniedError):
        tmp_lake.delete_object(key, role="analytics_readonly")


def test_iam_simulator_transport_and_encryption_denies() -> None:
    iam = IAMPolicySimulator()
    assert not iam.evaluate("ingestion", "s3:PutObject", "raw/a.csv", secure_transport=False)["allowed"]
    assert not iam.evaluate("ingestion", "s3:PutObject", "raw/a.csv", sse_algorithm="NONE")["allowed"]
    assert iam.evaluate("analytics_readonly", "s3:GetObject", "curated/orders/part-0.parquet")["allowed"]


def test_security_audit_passes(tmp_lake: LocalS3Lake) -> None:
    audit = run_security_audit(tmp_lake)
    assert audit["status"] == "PASS"
    assert all(check["passed"] for check in audit["policy_matrix_checks"])
    assert all(audit["json_policy_validity"].values())
