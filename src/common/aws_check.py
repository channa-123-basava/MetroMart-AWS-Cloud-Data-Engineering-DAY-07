"""Read-only AWS CLI / STS / environment readiness checker."""

from __future__ import annotations

import json
import shutil
import subprocess
from typing import Any


def _run_cmd(args: list[str], timeout: int = 10) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            args,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        return proc.returncode, proc.stdout.strip(), proc.stderr.strip()
    except (OSError, subprocess.TimeoutExpired) as exc:
        return 1, "", str(exc)


def check_aws_readiness() -> dict[str, Any]:
    aws_bin = shutil.which("aws")
    result: dict[str, Any] = {
        "aws_cli_available": aws_bin is not None,
        "aws_cli_path": aws_bin,
        "aws_cli_version": None,
        "configured_region": None,
        "authenticated": False,
        "caller_identity": None,
        "mode": "local_simulation",
        "reason": None,
    }
    if not aws_bin:
        result["reason"] = "AWS CLI binary not found on PATH."
        return result

    rc, out, _ = _run_cmd([aws_bin, "--version"])
    if rc == 0:
        result["aws_cli_version"] = out

    rc_reg, out_reg, _ = _run_cmd([aws_bin, "configure", "get", "region"])
    if rc_reg == 0 and out_reg:
        result["configured_region"] = out_reg

    rc_id, out_id, err_id = _run_cmd([aws_bin, "sts", "get-caller-identity", "--output", "json"])
    if rc_id == 0 and out_id:
        try:
            result["caller_identity"] = json.loads(out_id)
            result["authenticated"] = True
            result["mode"] = "aws_authenticated"
            result["reason"] = "AWS STS caller identity verified (no resources modified)."
        except json.JSONDecodeError:
            result["reason"] = "Unable to parse STS response."
    else:
        result["reason"] = err_id or "No AWS credentials configured."
    return result
