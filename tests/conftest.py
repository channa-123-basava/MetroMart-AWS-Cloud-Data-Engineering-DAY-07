import pytest
from pathlib import Path

from src.spark_session import create_spark_session


@pytest.fixture(scope="session", autouse=True)
def reset_failure_evidence():
    evidence_path = (
        Path(__file__).resolve().parents[1]
        / "output"
        / "execution_evidence"
        / "failure_scenario_results.json"
    )
    evidence_path.unlink(missing_ok=True)
    yield


@pytest.fixture(scope="session")
def spark():
    session = create_spark_session("MetroMartTests")
    yield session
    session.stop()

