"""Machine-readable data contract validator and schema-drift detector (Extension B & D)."""

from __future__ import annotations

from typing import Any

from src.common.config import load_data_contracts


class SchemaDriftError(ValueError):
    """Raised when a source violates its contract with breaking schema drift."""


def validate_csv_schema(
    source: str,
    columns: list[str],
    contracts: dict[str, Any] | None = None,
) -> dict[str, Any]:
    all_contracts = contracts or load_data_contracts()
    src_contract = all_contracts.get("sources", {}).get(source)
    if not src_contract:
        return {
            "source": source,
            "schema_version": "unknown",
            "compatible": False,
            "status": "UNKNOWN_SOURCE",
            "missing_required": [],
            "unexpected_columns": list(columns),
            "additive_optional": [],
            "reason": f"No contract registered for source '{source}'.",
        }

    col_set = [c.strip() for c in columns]
    required = list(src_contract.get("required_columns", []))
    optional = set(src_contract.get("optional_columns", []))
    missing = [c for c in required if c not in col_set]
    known = set(required) | optional
    additive_optional = [c for c in col_set if c in optional]
    unexpected = [c for c in col_set if c not in known]

    if missing:
        return {
            "source": source,
            "schema_version": src_contract.get("schema_version", "1.0"),
            "compatible": False,
            "status": "BREAKING_DRIFT",
            "missing_required": missing,
            "unexpected_columns": unexpected,
            "additive_optional": additive_optional,
            "reason": f"Breaking schema drift detected: missing required columns {missing}; unexpected columns {unexpected}.",
        }

    if unexpected:
        # Backward-compatible additive columns are allowed and logged (Extension B)
        return {
            "source": source,
            "schema_version": f"{src_contract.get('schema_version', '1.0')}+additive",
            "compatible": True,
            "status": "BACKWARD_COMPATIBLE_ADDITION",
            "missing_required": [],
            "unexpected_columns": unexpected,
            "additive_optional": additive_optional,
            "reason": f"Backward-compatible schema evolution: extra columns {unexpected} accepted without breaking contract.",
        }

    return {
        "source": source,
        "schema_version": src_contract.get("schema_version", "1.0"),
        "compatible": True,
        "status": "CONFORMANT",
        "missing_required": [],
        "unexpected_columns": [],
        "additive_optional": additive_optional,
        "reason": "Schema matches data contract.",
    }
