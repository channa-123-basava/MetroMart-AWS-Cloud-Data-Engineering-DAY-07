import os
import shutil
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def _find_java_home() -> Path:
    configured = os.environ.get("JAVA_HOME")
    candidates = []
    if configured:
        candidates.append(Path(configured))
    java = shutil.which("java")
    if java:
        candidates.append(Path(java).resolve().parent.parent)
    program_files = Path(os.environ.get("ProgramFiles", "C:/Program Files"))
    adoptium = program_files / "Eclipse Adoptium"
    candidates.extend(sorted(adoptium.glob("jdk-8*")))
    candidates.extend(sorted(adoptium.glob("jdk-17*"), reverse=True))
    for candidate in candidates:
        if (candidate / "bin" / "java.exe").exists() or (
            candidate / "bin" / "java"
        ).exists():
            return candidate
    raise RuntimeError(
        "Java 17 was not found. Install it and set JAVA_HOME before running the pipeline."
    )


def create_spark_session(app_name: str = "MetroMartETL") -> SparkSession:
    java_home = _find_java_home()
    os.environ["JAVA_HOME"] = str(java_home)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    hadoop_home = Path(__file__).resolve().parents[1] / "tools" / "winutils"
    if (hadoop_home / "bin" / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["hadoop.home.dir"] = str(hadoop_home)
        hadoop_bin = hadoop_home / "bin"
        os.environ["PATH"] = f"{hadoop_bin}{os.pathsep}{os.environ.get('PATH', '')}"
        os.environ["JAVA_TOOL_OPTIONS"] = (
            f"-Dhadoop.home.dir={hadoop_home} "
            f"-Djava.library.path={hadoop_bin}"
        )
    return (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )

