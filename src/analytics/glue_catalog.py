"""Member 4: Local AWS Glue Data Catalog mirror with Hive partition discovery (MSCK REPAIR equivalent)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from src.common.config import load_pipeline_config
from src.storage.data_lake import LocalS3Lake

EXPECTED_TABLES = {
    "orders": "order_date",
    "payments": "payment_date",
    "inventory_events": "event_date",
    "delivery_events": "event_date",
    "stream_events": "event_date",
    "customer_master": None,
}


def register_glue_catalog(
    lake: LocalS3Lake,
    run_id: str,
    config: dict[str, Any] | None = None,
    role: str = "transformation",
) -> dict[str, Any]:
    cfg = config or load_pipeline_config()
    db_name = cfg["project"]["glue_database"]
    bucket_name = cfg["project"]["bucket_name"]
    curated_root = lake.root / lake.zones["curated"]

    tables_meta: dict[str, Any] = {}
    for table_name, part_col in EXPECTED_TABLES.items():
        tdir = curated_root / table_name
        if not tdir.exists():
            tables_meta[table_name] = {
                "table_name": table_name,
                "status": "MISSING",
                "location": f"s3://{bucket_name}/curated/{table_name}/",
                "local_path": str(tdir),
                "partition_keys": [part_col] if part_col else [],
                "partitions": [],
                "parquet_files": 0,
                "row_count": 0,
                "total_bytes": 0,
                "columns": [],
            }
            continue

        pq_files = sorted(tdir.rglob("*.parquet"))
        partitions: list[str] = []
        if part_col:
            partitions = sorted(
                p.name for p in tdir.iterdir() if p.is_dir() and p.name.startswith(f"{part_col}=")
            )

        columns: list[dict[str, str]] = []
        row_count = 0
        total_bytes = 0
        for f in pq_files:
            pf = pq.ParquetFile(f)
            row_count += pf.metadata.num_rows
            total_bytes += f.stat().st_size
            if not columns:
                schema = pf.schema_arrow
                columns = [{"name": field.name, "type": str(field.type)} for field in schema]

        # Enforce sensitive-field governance metadata
        pii_exposed = any(c["name"].lower() == "email" for c in columns)

        tables_meta[table_name] = {
            "table_name": table_name,
            "database": db_name,
            "status": "REGISTERED" if pq_files else "EMPTY",
            "storage_format": "PARQUET",
            "compression": "SNAPPY",
            "location": f"s3://{bucket_name}/curated/{table_name}/",
            "local_path": str(tdir),
            "partition_keys": [part_col] if part_col else [],
            "partition_count": len(partitions),
            "partitions": partitions,
            "parquet_files": len(pq_files),
            "row_count": row_count,
            "total_bytes": total_bytes,
            "columns": columns,
            "pii_plaintext_email_exposed": pii_exposed,
            "access_policy": "analytics_readonly: SELECT only; no raw/curated_restricted access",
        }

    catalog_doc = {
        "database_name": db_name,
        "updated_by_run_id": run_id,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "table_count": len(tables_meta),
        "registered_count": sum(1 for t in tables_meta.values() if t["status"] == "REGISTERED"),
        "tables": tables_meta,
    }

    catalog_key = f"{lake.zones['metadata']}/glue_catalog.json"
    lake.put_bytes(
        json.dumps(catalog_doc, indent=2).encode("utf-8"),
        key=catalog_key,
        role=role,
        source="glue_catalog",
        run_id=run_id,
    )
    return catalog_doc


def load_glue_catalog(lake: LocalS3Lake) -> dict[str, Any]:
    path = lake.root / lake.zones["metadata"] / "glue_catalog.json"
    if not path.exists():
        return {"database_name": None, "table_count": 0, "registered_count": 0, "tables": {}}
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)
