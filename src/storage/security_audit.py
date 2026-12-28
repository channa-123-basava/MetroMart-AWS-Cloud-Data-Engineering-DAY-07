"""Member 1 security & governance verification checks."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.common.config import REPO_ROOT
from src.storage.data_lake import LocalS3Lake
from src.storage.iam_simulator import IAMPolicySimulator


def run_security_audit(lake: LocalS3Lake) -> dict[str, Any]:
    iam = IAMPolicySimulator(bucket_name=lake.bucket_name)

    access_matrix = [
        ("ingestion", "s3:PutObject", "raw/source=orders/ingest_date=2026-12-27/test.csv", True),
        ("ingestion", "s3:PutObject", "curated/orders/order_date=2026-12-27/part-0.parquet", False),
        ("ingestion", "s3:DeleteObject", "raw/source=orders/ingest_date=2026-12-27/test.csv", False),
        ("transformation", "s3:GetObject", "raw/source=orders/ingest_date=2026-12-27/test.csv", True),
        ("transformation", "s3:PutObject", "curated/orders/order_date=2026-12-27/part-0.parquet", True),
        ("transformation", "s3:PutObject", "raw/source=orders/ingest_date=2026-12-27/test.csv", False),
        ("analytics_readonly", "s3:GetObject", "curated/orders/order_date=2026-12-27/part-0.parquet", True),
        ("analytics_readonly", "s3:PutObject", "analytics/athena-results/query1.csv", True),
        ("analytics_readonly", "s3:PutObject", "raw/source=orders/ingest_date=2026-12-27/evil.csv", False),
        ("analytics_readonly", "s3:PutObject", "curated/orders/order_date=2026-12-27/tamper.parquet", False),
        ("analytics_readonly", "s3:GetObject", "raw/source=customer_master/ingest_date=2026-12-27/customer_master.csv", False),
        ("analytics_readonly", "s3:GetObject", "curated_restricted/customers_pii/part-0.parquet", False),
    ]

    policy_checks = []
    all_passed = True
    for role, action, key, expected_allowed in access_matrix:
        res = iam.evaluate(role=role, action=action, object_key=key)
        passed = res["allowed"] == expected_allowed
        all_passed = all_passed and passed
        policy_checks.append({**res, "expected_allowed": expected_allowed, "passed": passed})

    # Verify insecure transport & unencrypted upload denials
    http_res = iam.evaluate("ingestion", "s3:PutObject", "raw/test.csv", secure_transport=False)
    unenc_res = iam.evaluate("ingestion", "s3:PutObject", "raw/test.csv", sse_algorithm="NONE")
    transport_check_passed = (not http_res["allowed"]) and (not unenc_res["allowed"])
    all_passed = all_passed and transport_check_passed

    # Validate IAM & lifecycle JSON files parse cleanly
    json_files = [
        REPO_ROOT / "infra" / "iam" / "ingestion_role_policy.json",
        REPO_ROOT / "infra" / "iam" / "transformation_role_policy.json",
        REPO_ROOT / "infra" / "iam" / "analytics_readonly_role_policy.json",
        REPO_ROOT / "infra" / "iam" / "bucket_policy.json",
        REPO_ROOT / "infra" / "kms" / "kms_key_policy.json",
        REPO_ROOT / "infra" / "s3" / "lifecycle_policy.json",
    ]
    json_validity = {}
    for jf in json_files:
        try:
            with jf.open("r", encoding="utf-8") as fh:
                json.load(fh)
            json_validity[str(jf.relative_to(REPO_ROOT).as_posix())] = True
        except Exception:
            json_validity[str(jf.relative_to(REPO_ROOT).as_posix())] = False
            all_passed = False

    # Check lake flags
    lake_controls = {
        "versioning_enabled": lake.versioning_enabled,
        "encryption_at_rest": lake.encryption_at_rest,
        "kms_key_alias": lake.kms_key_alias,
        "block_public_access": lake.block_public_access,
        "distinct_zones_present": all(
            (lake.root / p).exists() for p in lake.zones.values()
        ),
    }
    if not (
        lake_controls["versioning_enabled"]
        and lake_controls["encryption_at_rest"] == "aws:kms"
        and lake_controls["block_public_access"]
        and lake_controls["distinct_zones_present"]
    ):
        all_passed = False

    return {
        "status": "PASS" if all_passed else "FAIL",
        "lake_controls": lake_controls,
        "policy_matrix_checks": policy_checks,
        "transport_and_encryption_checks": {
            "insecure_http_denied": not http_res["allowed"],
            "unencrypted_put_denied": not unenc_res["allowed"],
            "passed": transport_check_passed,
        },
        "json_policy_validity": json_validity,
    }
