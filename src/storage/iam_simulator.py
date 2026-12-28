"""IAM policy evaluation simulator reading actual infra/iam/*.json policies."""

from __future__ import annotations

import fnmatch
import json
from pathlib import Path
from typing import Any

from src.common.config import REPO_ROOT


class PermissionDeniedError(PermissionError):
    """Raised when an IAM identity or bucket policy denies an S3 action."""


ROLE_POLICY_FILES = {
    "ingestion": REPO_ROOT / "infra" / "iam" / "ingestion_role_policy.json",
    "transformation": REPO_ROOT / "infra" / "iam" / "transformation_role_policy.json",
    "analytics_readonly": REPO_ROOT / "infra" / "iam" / "analytics_readonly_role_policy.json",
}

BUCKET_POLICY_FILE = REPO_ROOT / "infra" / "iam" / "bucket_policy.json"
ROLE_ARNS = {
    "ingestion": "arn:aws:iam::ACCOUNT_ID_PLACEHOLDER:role/metromart-ingestion-role",
    "transformation": "arn:aws:iam::ACCOUNT_ID_PLACEHOLDER:role/metromart-transformation-role",
    "analytics_readonly": "arn:aws:iam::ACCOUNT_ID_PLACEHOLDER:role/metromart-analytics-readonly-role",
}


def _as_list(value: Any) -> list[str]:
    if value is None:
        return []
    return value if isinstance(value, list) else [str(value)]


def _matches_any(value: str, patterns: list[str]) -> bool:
    for pat in patterns:
        if fnmatch.fnmatchcase(value, pat):
            return True
    return False


def _statement_matches(
    stmt: dict[str, Any],
    action: str,
    resource_arn: str,
    bucket_arn: str,
    object_key: str,
) -> bool:
    actions = _as_list(stmt.get("Action"))
    if not _matches_any(action, actions):
        return False

    resources = _as_list(stmt.get("Resource"))
    target = bucket_arn if action == "s3:ListBucket" else resource_arn
    if not _matches_any(target, resources):
        return False

    cond = stmt.get("Condition", {})
    if isinstance(cond, dict) and "StringLike" in cond:
        prefix_pats = _as_list(cond["StringLike"].get("s3:prefix"))
        if prefix_pats and action == "s3:ListBucket":
            clean_key = object_key.lstrip("/")
            if not _matches_any(clean_key, prefix_pats):
                return False
    return True


def _principal_matches(stmt: dict[str, Any], principal_arn: str) -> bool:
    principal = stmt.get("Principal")
    if principal == "*":
        return True
    if isinstance(principal, dict):
        aws_principals = _as_list(principal.get("AWS"))
        return _matches_any(principal_arn, aws_principals)
    return False


class IAMPolicySimulator:
    """Evaluates least-privilege Allow/Deny rules directly from repo IAM & bucket JSON policies."""

    def __init__(self, bucket_name: str = "metromart-datalake-dev-ap-south-1") -> None:
        self.bucket_name = bucket_name
        self.bucket_arn = f"arn:aws:s3:::{bucket_name}"
        self.role_policies: dict[str, dict[str, Any]] = {}
        for role, path in ROLE_POLICY_FILES.items():
            with path.open("r", encoding="utf-8") as fh:
                self.role_policies[role] = json.load(fh)
        with BUCKET_POLICY_FILE.open("r", encoding="utf-8") as fh:
            self.bucket_policy = json.load(fh)

    def evaluate(
        self,
        role: str,
        action: str,
        object_key: str,
        secure_transport: bool = True,
        sse_algorithm: str = "aws:kms",
    ) -> dict[str, Any]:
        if role not in self.role_policies:
            return {
                "allowed": False,
                "role": role,
                "action": action,
                "object_key": object_key,
                "matched_statement": None,
                "reason": f"Unknown role '{role}' (implicit deny).",
            }

        clean_key = object_key.lstrip("/").replace("\\", "/")
        resource_arn = f"{self.bucket_arn}/{clean_key}"
        principal_arn = ROLE_ARNS[role]

        # 1. Bucket policy explicit denies (transport, encryption, principal-specific)
        for stmt in self.bucket_policy.get("Statement", []):
            if stmt.get("Effect") != "Deny":
                continue
            sid = stmt.get("Sid", "BucketDeny")
            if not _principal_matches(stmt, principal_arn):
                continue
            if not _statement_matches(stmt, action, resource_arn, self.bucket_arn, clean_key):
                continue
            cond = stmt.get("Condition", {})
            if "Bool" in cond and cond["Bool"].get("aws:SecureTransport") == "false":
                if not secure_transport:
                    return {
                        "allowed": False,
                        "role": role,
                        "action": action,
                        "object_key": clean_key,
                        "matched_statement": sid,
                        "reason": "Explicit DENY by bucket policy: insecure transport (non-HTTPS).",
                    }
                continue
            if "StringNotEquals" in cond and cond["StringNotEquals"].get("s3:x-amz-server-side-encryption"):
                required = cond["StringNotEquals"]["s3:x-amz-server-side-encryption"]
                if action == "s3:PutObject" and sse_algorithm != required:
                    return {
                        "allowed": False,
                        "role": role,
                        "action": action,
                        "object_key": clean_key,
                        "matched_statement": sid,
                        "reason": f"Explicit DENY by bucket policy: encryption must be '{required}'.",
                    }
                continue
            if "ArnNotLike" in cond and cond["ArnNotLike"].get("aws:PrincipalArn"):
                allowed_arn = cond["ArnNotLike"]["aws:PrincipalArn"]
                if not fnmatch.fnmatchcase(principal_arn, allowed_arn):
                    return {
                        "allowed": False,
                        "role": role,
                        "action": action,
                        "object_key": clean_key,
                        "matched_statement": sid,
                        "reason": f"Explicit DENY by bucket policy ({sid}).",
                    }
                continue
            return {
                "allowed": False,
                "role": role,
                "action": action,
                "object_key": clean_key,
                "matched_statement": sid,
                "reason": f"Explicit DENY by bucket policy ({sid}).",
            }

        # 2. Identity policy explicit DENY always overrides ALLOW
        policy = self.role_policies[role]
        for stmt in policy.get("Statement", []):
            if stmt.get("Effect") == "Deny" and _statement_matches(
                stmt, action, resource_arn, self.bucket_arn, clean_key
            ):
                return {
                    "allowed": False,
                    "role": role,
                    "action": action,
                    "object_key": clean_key,
                    "matched_statement": stmt.get("Sid", "IdentityDeny"),
                    "reason": f"Explicit DENY by IAM role policy '{role}' ({stmt.get('Sid')}).",
                }

        # 3. Identity policy ALLOW
        for stmt in policy.get("Statement", []):
            if stmt.get("Effect") == "Allow" and _statement_matches(
                stmt, action, resource_arn, self.bucket_arn, clean_key
            ):
                return {
                    "allowed": True,
                    "role": role,
                    "action": action,
                    "object_key": clean_key,
                    "matched_statement": stmt.get("Sid", "IdentityAllow"),
                    "reason": f"ALLOWED by IAM role policy '{role}' ({stmt.get('Sid')}).",
                }

        # 4. Implicit DENY
        return {
            "allowed": False,
            "role": role,
            "action": action,
            "object_key": clean_key,
            "matched_statement": None,
            "reason": f"Implicit DENY: role '{role}' has no Allow statement for {action} on {clean_key}.",
        }
