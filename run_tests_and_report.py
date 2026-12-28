import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from generate_pdf_report import generate_report


def main() -> None:
    project_root = Path(__file__).resolve().parent
    evidence_dir = project_root / "output" / "execution_evidence"
    evidence_dir.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "-q"],
        cwd=project_root,
        text=True,
        capture_output=True,
    )
    evidence = {
        "run_at": datetime.now(timezone.utc).isoformat(),
        "return_code": result.returncode,
        "status": "PASS" if result.returncode == 0 else "FAIL",
        "stdout": result.stdout,
        "stderr": result.stderr,
    }
    (evidence_dir / "pytest_results.json").write_text(
        json.dumps(evidence, indent=2), encoding="utf-8"
    )
    print(result.stdout)
    print(result.stderr)
    if result.returncode != 0:
        raise SystemExit(result.returncode)
    generate_report()


if __name__ == "__main__":
    main()

