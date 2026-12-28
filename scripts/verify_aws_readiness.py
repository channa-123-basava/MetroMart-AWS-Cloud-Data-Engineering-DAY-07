"""CLI helper: checks AWS CLI, region, and STS identity (strictly read-only)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.aws_check import check_aws_readiness


def main() -> None:
    report = check_aws_readiness()
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
