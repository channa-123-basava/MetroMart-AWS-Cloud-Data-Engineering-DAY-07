"""Member 3: Reproducible local ETL engine producing Snappy-compressed Hive-partitioned Parquet.

Implements the exact same business logic, validation rules, deterministic deduplication
winner rules, PII email protection, incremental watermark/ledger loading, late-event
backfill tracking, and partition compaction as `src/etl/glue_pyspark_job.py`.
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.common.config import load_data_contracts, load_pipeline_config
from src.etl.quality_checks import (
    build_dq_summary,
    hash_email,
    is_valid_email,
    mask_email,
    parse_mixed_timestamp,
    safe_float,
    safe_int,
    standardise_enum,
)
from src.ingestion.ingestion_ledger import IngestionLedger
from src.storage.data_lake import LocalS3Lake

PAYMENT_STATUS_PRIORITY = {"SETTLED": 4, "REFUNDED": 3, "PENDING": 2, "FAILED": 1}


def _row_hash(row: dict[str, Any]) -> str:
    canonical = json.dumps(row, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _read_csv_rows(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _write_quarantine(
    lake: LocalS3Lake,
    source: str,
    run_id: str,
    ingest_date: str,
    rejected: list[dict[str, Any]],
    role: str = "transformation",
) -> None:
    if not rejected:
        return
    by_reason: dict[str, list[dict[str, Any]]] = {}
    for rec in rejected:
        by_reason.setdefault(rec["reason"], []).append(rec)
    for reason, items in by_reason.items():
        q_key = (
            f"{lake.zones['quarantine']}/source={source}/ingest_date={ingest_date}/"
            f"reason={reason}/{run_id}_etl_rejected.jsonl"
        )
        payload = ("\n".join(json.dumps(x, default=str) for x in items) + "\n").encode("utf-8")
        lake.put_bytes(payload, key=q_key, role=role, source=source, run_id=run_id)


def _read_existing_partition(part_dir: Path) -> pd.DataFrame | None:
    if not part_dir.exists():
        return None
    pq_files = sorted(part_dir.glob("*.parquet"))
    if not pq_files:
        return None
    tables = [pq.read_table(f) for f in pq_files]
    return pa.concat_tables(tables, promote_options="default").to_pandas()


def _atomic_write_parquet(df: pd.DataFrame, target_file: Path, compression: str = "snappy") -> dict[str, Any]:
    target_file.parent.mkdir(parents=True, exist_ok=True)
    tmp = target_file.with_suffix(".parquet.tmp")
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, tmp, compression=compression)
    tmp.replace(target_file)
    return {"file": str(target_file), "rows": len(df), "bytes": target_file.stat().st_size}


def _upsert_partitioned_parquet(
    lake: LocalS3Lake,
    dataset_name: str,
    new_df: pd.DataFrame,
    partition_col: str | None,
    business_key: str,
    sort_cols: list[str],
    sort_asc: list[bool],
    compression: str = "snappy",
    compact: bool = True,
) -> dict[str, Any]:
    """Merges incremental batch rows into affected curated partitions with deterministic dedup."""
    base_dir = lake.root / lake.zones["curated"] / dataset_name
    base_dir.mkdir(parents=True, exist_ok=True)
    affected_partitions: list[str] = []
    files_written: list[dict[str, Any]] = []
    cross_run_dups = 0
    compaction_stats = {"files_before": 0, "files_after": 0}

    if new_df.empty:
        return {
            "affected_partitions": [],
            "files_written": [],
            "cross_run_duplicates_removed": 0,
            "compaction": compaction_stats,
        }

    def _merge_and_write(part_df: pd.DataFrame, part_dir: Path, part_label: str) -> None:
        nonlocal cross_run_dups
        existing_files = sorted(part_dir.glob("*.parquet")) if part_dir.exists() else []
        compaction_stats["files_before"] += max(1, len(existing_files))
        existing_df = _read_existing_partition(part_dir)
        if existing_df is not None and not existing_df.empty:
            if partition_col and partition_col not in existing_df.columns and "=" in part_label:
                existing_df[partition_col] = part_label.split("=", 1)[1]
            combined = pd.concat([existing_df, part_df], ignore_index=True)
            before_n = len(combined)
            combined = combined.sort_values(by=sort_cols, ascending=sort_asc, kind="mergesort")
            combined = combined.drop_duplicates(subset=[business_key], keep="first").reset_index(drop=True)
            # Track rows deduplicated against already-curated history
            cross_run_dups += max(0, before_n - len(combined))
        else:
            combined = part_df.sort_values(by=sort_cols, ascending=sort_asc, kind="mergesort")
            combined = combined.drop_duplicates(subset=[business_key], keep="first").reset_index(drop=True)

        # Remove helper sort columns if prefixed with __
        drop_helpers = [c for c in combined.columns if c.startswith("__")]
        if drop_helpers:
            combined = combined.drop(columns=drop_helpers)

        # Drop Hive partition column from inside file to avoid duplicate column ambiguity in Athena/DuckDB
        # Wait: keeping it out of the Parquet payload matches AWS Hive partitioning standards!
        write_df = combined.drop(columns=[partition_col]) if (partition_col and partition_col in combined.columns) else combined
        if partition_col:
            target = part_dir / "part-00000.parquet"
        else:
            target = part_dir / "part-00000.parquet"

        if compact and existing_files:
            for old_f in existing_files:
                if old_f != target:
                    old_f.unlink()

        info = _atomic_write_parquet(write_df, target, compression=compression)
        compaction_stats["files_after"] += 1
        files_written.append({**info, "partition": part_label})

    if partition_col is None:
        affected_partitions.append("ALL")
        _merge_and_write(new_df.copy(), base_dir, "ALL")
    else:
        for part_val, group in new_df.groupby(partition_col, sort=True):
            part_label = f"{partition_col}={part_val}"
            affected_partitions.append(part_label)
            part_dir = base_dir / part_label
            _merge_and_write(group.copy(), part_dir, part_label)

    return {
        "affected_partitions": affected_partitions,
        "files_written": files_written,
        "cross_run_duplicates_removed": cross_run_dups,
        "compaction": compaction_stats,
    }


def compact_curated_dataset(lake: LocalS3Lake, dataset_name: str, compression: str = "snappy") -> dict[str, Any]:
    """Advanced Extension F: Compacts multiple small Parquet files per partition into single files."""
    base_dir = lake.root / lake.zones["curated"] / dataset_name
    if not base_dir.exists():
        return {"dataset": dataset_name, "files_before": 0, "files_after": 0, "bytes_before": 0, "bytes_after": 0}
    part_dirs = [p for p in base_dir.iterdir() if p.is_dir() and "=" in p.name]
    if not part_dirs:
        part_dirs = [base_dir]
    files_before = 0
    files_after = 0
    bytes_before = 0
    bytes_after = 0
    for pdir in sorted(part_dirs):
        pqs = sorted(pdir.glob("*.parquet"))
        if not pqs:
            continue
        files_before += len(pqs)
        bytes_before += sum(f.stat().st_size for f in pqs)
        if len(pqs) > 1:
            merged = pa.concat_tables([pq.read_table(f) for f in pqs], promote_options="default").to_pandas()
            target = pdir / "part-00000.parquet"
            _atomic_write_parquet(merged, target, compression=compression)
            for f in pqs:
                if f != target:
                    f.unlink()
            bytes_after += target.stat().st_size
            files_after += 1
        else:
            bytes_after += pqs[0].stat().st_size
            files_after += 1
    return {
        "dataset": dataset_name,
        "files_before": files_before,
        "files_after": files_after,
        "bytes_before": bytes_before,
        "bytes_after": bytes_after,
    }


def _transform_orders(
    rows: list[dict[str, Any]],
    cfg: dict[str, Any],
    contracts: dict[str, Any],
    run_id: str,
) -> tuple[pd.DataFrame, list[dict[str, Any]], int]:
    ch_map = cfg["etl"]["channel_mapping"]
    st_map = cfg["etl"]["order_status_mapping"]
    allowed_ch = set(contracts["sources"]["orders"]["allowed_values"]["channel"])
    allowed_st = set(contracts["sources"]["orders"]["allowed_values"]["order_status"])

    valid: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for r in rows:
        def rej(reason: str) -> None:
            rejected.append({"run_id": run_id, "source": "orders", "reason": reason, "raw_record": r})

        oid = str(r.get("order_id", "") or "").strip()
        cid = str(r.get("customer_id", "") or "").strip()
        pid = str(r.get("product_id", "") or "").strip()
        if not oid or not cid or not pid:
            rej("MISSING_MANDATORY_KEY")
            continue
        channel = standardise_enum(r.get("channel"), ch_map, allowed_ch)
        if not channel:
            rej("INVALID_CHANNEL")
            continue
        status = standardise_enum(r.get("order_status"), st_map, allowed_st)
        if not status:
            rej("INVALID_ORDER_STATUS")
            continue
        odt = parse_mixed_timestamp(r.get("order_timestamp"))
        if odt is None:
            rej("INVALID_TIMESTAMP")
            continue
        qty = safe_int(r.get("quantity"))
        if qty is None or qty <= 0:
            rej("INVALID_QUANTITY")
            continue
        price = safe_float(r.get("unit_price"))
        if price is None or price < 0:
            rej("INVALID_UNIT_PRICE")
            continue
        disc = safe_float(r.get("discount"))
        if disc is None or disc < 0:
            rej("INVALID_DISCOUNT")
            continue
        gross = round(qty * price, 2)
        if disc > gross:
            rej("DISCOUNT_EXCEEDS_GROSS")
            continue
        net = round(gross - disc, 2)
        if net < 0:
            rej("NEGATIVE_NET_AMOUNT")
            continue

        rec: dict[str, Any] = {
            "order_id": oid,
            "customer_id": cid,
            "product_id": pid,
            "channel": channel,
            "order_timestamp": odt.isoformat(),
            "order_date": odt.strftime("%Y-%m-%d"),
            "quantity": int(qty),
            "unit_price": round(price, 2),
            "discount": round(disc, 2),
            "gross_amount": gross,
            "net_amount": net,
            "order_status": status,
            "ingestion_time": r.get("_ingestion_time", now_iso),
            "run_id": run_id,
            "row_hash": _row_hash(r),
        }
        # Optional backward-compatible additive columns (Extension B)
        if "promo_code" in r and str(r.get("promo_code") or "").strip():
            rec["promo_code"] = str(r["promo_code"]).strip()
        valid.append(rec)

    if not valid:
        return pd.DataFrame(), rejected, 0
    df = pd.DataFrame(valid)
    before = len(df)
    # Deterministic winner rule: latest order_timestamp, latest ingestion_time, highest row_hash
    df = df.sort_values(
        by=["order_timestamp", "ingestion_time", "row_hash"],
        ascending=[False, False, False],
        kind="mergesort",
    )
    df = df.drop_duplicates(subset=["order_id"], keep="first").reset_index(drop=True)
    return df, rejected, before - len(df)


def _transform_payments(
    rows: list[dict[str, Any]],
    cfg: dict[str, Any],
    contracts: dict[str, Any],
    run_id: str,
) -> tuple[pd.DataFrame, list[dict[str, Any]], int]:
    st_map = cfg["etl"]["payment_status_mapping"]
    allowed_st = set(contracts["sources"]["payments"]["allowed_values"]["payment_status"])
    allowed_pm = set(contracts["sources"]["payments"]["allowed_values"]["payment_method"])

    valid: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for r in rows:
        def rej(reason: str) -> None:
            rejected.append({"run_id": run_id, "source": "payments", "reason": reason, "raw_record": r})

        pay_id = str(r.get("payment_id", "") or "").strip()
        oid = str(r.get("order_id", "") or "").strip()
        if not pay_id or not oid:
            rej("MISSING_MANDATORY_KEY")
            continue
        pdt = parse_mixed_timestamp(r.get("payment_timestamp"))
        if pdt is None:
            rej("INVALID_TIMESTAMP")
            continue
        amt = safe_float(r.get("payment_amount"))
        if amt is None or amt < 0:
            rej("INVALID_PAYMENT_AMOUNT")
            continue
        status = standardise_enum(r.get("payment_status"), st_map, allowed_st)
        if not status:
            rej("INVALID_PAYMENT_STATUS")
            continue
        method = str(r.get("payment_method", "") or "").strip().upper()
        if method not in allowed_pm:
            rej("INVALID_PAYMENT_METHOD")
            continue
        valid.append(
            {
                "payment_id": pay_id,
                "order_id": oid,
                "payment_timestamp": pdt.isoformat(),
                "payment_date": pdt.strftime("%Y-%m-%d"),
                "payment_amount": round(amt, 2),
                "payment_status": status,
                "payment_method": method,
                "status_priority": PAYMENT_STATUS_PRIORITY.get(status, 0),
                "ingestion_time": r.get("_ingestion_time", now_iso),
                "run_id": run_id,
                "row_hash": _row_hash(r),
            }
        )

    if not valid:
        return pd.DataFrame(), rejected, 0
    df = pd.DataFrame(valid)
    before = len(df)
    df = df.sort_values(
        by=["payment_timestamp", "status_priority", "ingestion_time", "row_hash"],
        ascending=[False, False, False, False],
        kind="mergesort",
    )
    df = df.drop_duplicates(subset=["payment_id"], keep="first").reset_index(drop=True)
    return df, rejected, before - len(df)


def _transform_inventory(
    rows: list[dict[str, Any]],
    contracts: dict[str, Any],
    run_id: str,
) -> tuple[pd.DataFrame, list[dict[str, Any]], int]:
    allowed_types = set(contracts["sources"]["inventory_events"]["allowed_values"]["event_type"])
    valid: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for r in rows:
        def rej(reason: str) -> None:
            rejected.append({"run_id": run_id, "source": "inventory_events", "reason": reason, "raw_record": r})

        eid = str(r.get("event_id", "") or "").strip()
        pid = str(r.get("product_id", "") or "").strip()
        loc = str(r.get("location_id", "") or "").strip()
        if not eid or not pid or not loc:
            rej("MISSING_MANDATORY_KEY")
            continue
        edt = parse_mixed_timestamp(r.get("event_timestamp"))
        if edt is None:
            rej("INVALID_TIMESTAMP")
            continue
        chg = safe_int(r.get("stock_change"))
        if chg is None:
            rej("INVALID_STOCK_CHANGE")
            continue
        etype = str(r.get("event_type", "") or "").strip().upper()
        if etype not in allowed_types:
            rej("INVALID_EVENT_TYPE")
            continue
        valid.append(
            {
                "event_id": eid,
                "product_id": pid,
                "event_timestamp": edt.isoformat(),
                "event_date": edt.strftime("%Y-%m-%d"),
                "location_id": loc.upper(),
                "stock_change": int(chg),
                "event_type": etype,
                "ingestion_time": r.get("_ingestion_time", now_iso),
                "run_id": run_id,
                "row_hash": _row_hash(r),
            }
        )

    if not valid:
        return pd.DataFrame(), rejected, 0
    df = pd.DataFrame(valid)
    before = len(df)
    df = df.sort_values(
        by=["event_timestamp", "ingestion_time", "row_hash"],
        ascending=[False, False, False],
        kind="mergesort",
    )
    df = df.drop_duplicates(subset=["event_id"], keep="first").reset_index(drop=True)
    return df, rejected, before - len(df)


def _transform_delivery(
    rows: list[dict[str, Any]],
    cfg: dict[str, Any],
    contracts: dict[str, Any],
    run_id: str,
) -> tuple[pd.DataFrame, list[dict[str, Any]], int]:
    st_map = cfg["etl"]["delivery_status_mapping"]
    allowed_st = set(contracts["sources"]["delivery_events"]["allowed_values"]["delivery_status"])
    valid: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for r in rows:
        def rej(reason: str) -> None:
            rejected.append({"run_id": run_id, "source": "delivery_events", "reason": reason, "raw_record": r})

        eid = str(r.get("event_id", "") or "").strip()
        oid = str(r.get("order_id", "") or "").strip()
        loc = str(r.get("location_id", "") or "").strip()
        if not eid or not oid or not loc:
            rej("MISSING_MANDATORY_KEY")
            continue
        edt = parse_mixed_timestamp(r.get("event_timestamp"))
        if edt is None:
            rej("INVALID_TIMESTAMP")
            continue
        status = standardise_enum(r.get("delivery_status"), st_map, allowed_st)
        if not status:
            rej("INVALID_DELIVERY_STATUS")
            continue
        valid.append(
            {
                "event_id": eid,
                "order_id": oid,
                "event_timestamp": edt.isoformat(),
                "event_date": edt.strftime("%Y-%m-%d"),
                "delivery_status": status,
                "location_id": loc.upper(),
                "ingestion_time": r.get("_ingestion_time", now_iso),
                "run_id": run_id,
                "row_hash": _row_hash(r),
            }
        )

    if not valid:
        return pd.DataFrame(), rejected, 0
    df = pd.DataFrame(valid)
    before = len(df)
    df = df.sort_values(
        by=["event_timestamp", "ingestion_time", "row_hash"],
        ascending=[False, False, False],
        kind="mergesort",
    )
    df = df.drop_duplicates(subset=["event_id"], keep="first").reset_index(drop=True)
    return df, rejected, before - len(df)


def _transform_customers(
    rows: list[dict[str, Any]],
    cfg: dict[str, Any],
    contracts: dict[str, Any],
    run_id: str,
) -> tuple[pd.DataFrame, list[dict[str, Any]], int]:
    allowed_seg = set(contracts["sources"]["customer_master"]["allowed_values"]["customer_segment"])
    salt = os.environ.get(
        cfg["etl"].get("pii_salt_env_var", "METROMART_PII_SALT"),
        cfg["etl"].get("default_pii_salt_demo", "metromart-synthetic-demo-salt-v1"),
    )
    valid: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat()

    for r in rows:
        def rej(reason: str) -> None:
            rejected.append({"run_id": run_id, "source": "customer_master", "reason": reason, "raw_record": r})

        cid = str(r.get("customer_id", "") or "").strip()
        city = str(r.get("city", "") or "").strip()
        seg = str(r.get("customer_segment", "") or "").strip().upper()
        email = str(r.get("email", "") or "").strip()
        if not cid or not city:
            rej("MISSING_MANDATORY_KEY")
            continue
        if seg not in allowed_seg:
            rej("INVALID_CUSTOMER_SEGMENT")
            continue
        if not is_valid_email(email):
            rej("INVALID_EMAIL")
            continue
        # PII protection: exclude plaintext email from general curated zone!
        valid.append(
            {
                "customer_id": cid,
                "city": city.title(),
                "customer_segment": seg,
                "email_masked": mask_email(email),
                "email_hash": hash_email(email, salt),
                "ingestion_time": r.get("_ingestion_time", now_iso),
                "run_id": run_id,
                "row_hash": _row_hash({"customer_id": cid, "city": city, "customer_segment": seg}),
            }
        )

    if not valid:
        return pd.DataFrame(), rejected, 0
    df = pd.DataFrame(valid)
    before = len(df)
    df = df.sort_values(by=["ingestion_time", "row_hash"], ascending=[False, False], kind="mergesort")
    df = df.drop_duplicates(subset=["customer_id"], keep="first").reset_index(drop=True)
    return df, rejected, before - len(df)


def run_local_etl(
    lake: LocalS3Lake,
    run_id: str,
    ledger: IngestionLedger | None = None,
    config: dict[str, Any] | None = None,
    contracts: dict[str, Any] | None = None,
    ingest_date: str | None = None,
    role: str = "transformation",
) -> dict[str, Any]:
    """Incrementally transforms LANDED raw files into Snappy-compressed partitioned Parquet."""
    t0 = time.perf_counter()
    cfg = config or load_pipeline_config()
    ct = contracts or load_data_contracts()
    ledger = ledger or IngestionLedger(lake.root / lake.zones["metadata"] / "ingestion_ledger.db")
    date_part = ingest_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    compression = cfg["etl"].get("compression", "snappy")
    compact = bool(cfg["etl"].get("compact_partitions", True))
    partitions_cfg = cfg["etl"]["partitions"]

    dq_reports: dict[str, dict[str, Any]] = {}
    batch_sources = [
        ("orders", "order_id", ["order_timestamp", "ingestion_time", "row_hash"], [False, False, False]),
        ("payments", "payment_id", ["payment_timestamp", "status_priority", "ingestion_time", "row_hash"], [False, False, False, False]),
        ("inventory_events", "event_id", ["event_timestamp", "ingestion_time", "row_hash"], [False, False, False]),
        ("delivery_events", "event_id", ["event_timestamp", "ingestion_time", "row_hash"], [False, False, False]),
        ("customer_master", "customer_id", ["ingestion_time", "row_hash"], [False, False]),
    ]

    for source, bkey, sort_cols, sort_asc in batch_sources:
        pending_files = ledger.get_files_by_status(source=source, statuses=("LANDED",))
        raw_rows: list[dict[str, Any]] = []
        for fentry in pending_files:
            raw_key = fentry["raw_key"]
            # Access check through IAM simulator (transformation can READ raw, cannot WRITE raw)
            raw_bytes = lake.get_bytes(raw_key, role=role)
            raw_path = lake.root / Path(raw_key)
            for row in _read_csv_rows(raw_path):
                row["_ingestion_time"] = fentry["arrival_time"]
                raw_rows.append(row)
            _ = raw_bytes  # accessed cleanly via IAM policy

        if not raw_rows:
            dq_reports[source] = build_dq_summary(
                source=source,
                input_count=0,
                accepted_count=0,
                rejected_count=0,
                duplicate_count=0,
                reason_counts={},
                schema_version=ct["sources"][source].get("schema_version", "1.0"),
            )
            continue

        if source == "orders":
            df_valid, rejected, intra_dups = _transform_orders(raw_rows, cfg, ct, run_id)
        elif source == "payments":
            df_valid, rejected, intra_dups = _transform_payments(raw_rows, cfg, ct, run_id)
        elif source == "inventory_events":
            df_valid, rejected, intra_dups = _transform_inventory(raw_rows, ct, run_id)
        elif source == "delivery_events":
            df_valid, rejected, intra_dups = _transform_delivery(raw_rows, cfg, ct, run_id)
        else:
            df_valid, rejected, intra_dups = _transform_customers(raw_rows, cfg, ct, run_id)

        _write_quarantine(lake, source, run_id, date_part, rejected, role=role)

        # IAM check for writing curated zone
        probe_key = f"{lake.zones['curated']}/{source}/part-00000.parquet"
        lake._check_access(role=role, action="s3:PutObject", key=probe_key)

        part_cols = partitions_cfg.get(source, [])
        part_col = part_cols[0] if part_cols else None
        write_res = _upsert_partitioned_parquet(
            lake=lake,
            dataset_name=source,
            new_df=df_valid,
            partition_col=part_col,
            business_key=bkey,
            sort_cols=sort_cols,
            sort_asc=sort_asc,
            compression=compression,
            compact=compact,
        )

        # Update watermark from accepted timestamp column if present
        ts_col_map = {
            "orders": "order_timestamp",
            "payments": "payment_timestamp",
            "inventory_events": "event_timestamp",
            "delivery_events": "event_timestamp",
        }
        if source in ts_col_map and not df_valid.empty:
            ledger.update_watermark(source, str(df_valid[ts_col_map[source]].max()), run_id)

        # Mark files PROCESSED in durable ledger
        ledger.mark_files_processed(source=source, status="PROCESSED")

        reason_counts = dict(Counter(r["reason"] for r in rejected))
        dq_reports[source] = {
            **build_dq_summary(
                source=source,
                input_count=len(raw_rows),
                accepted_count=len(df_valid),
                rejected_count=len(rejected),
                duplicate_count=intra_dups,
                reason_counts=reason_counts,
                affected_partitions=write_res["affected_partitions"],
                schema_version=ct["sources"][source].get("schema_version", "1.0"),
            ),
            "cross_run_duplicates_removed": write_res["cross_run_duplicates_removed"],
            "parquet_files_written": len(write_res["files_written"]),
            "compaction": write_res["compaction"],
        }

    # Stream events staging -> curated Parquet
    pending_stream = ledger.get_files_by_status(source="stream_events", statuses=("LANDED",))
    stream_rows: list[dict[str, Any]] = []
    stream_input = 0
    stream_dups = 0
    stream_rej = 0
    stream_late = 0
    for fentry in pending_stream:
        meta = json.loads(fentry.get("metadata_json") or "{}")
        stream_input += int(fentry.get("row_count", 0))
        stream_dups += int(meta.get("duplicates", 0))
        stream_rej += int(meta.get("quarantined", 0))
        stream_late += int(meta.get("late_events", 0))
        staging_key = meta.get("staging_key")
        if staging_key and (lake.root / Path(staging_key)).exists():
            with (lake.root / Path(staging_key)).open("r", encoding="utf-8") as fh:
                for line in fh:
                    if line.strip():
                        stream_rows.append(json.loads(line))

    if stream_rows:
        sdf = pd.DataFrame(stream_rows)
        # Ensure consistent numeric/nullable types
        for num_col in ("payload_amount", "payload_stock_change", "ingest_lag_seconds"):
            if num_col in sdf.columns:
                sdf[num_col] = pd.to_numeric(sdf[num_col], errors="coerce")
        write_res = _upsert_partitioned_parquet(
            lake=lake,
            dataset_name="stream_events",
            new_df=sdf,
            partition_col="event_date",
            business_key="event_id",
            sort_cols=["ingestion_time", "sequence_number"],
            sort_asc=[True, True],
            compression=compression,
            compact=compact,
        )
        ledger.mark_files_processed(source="stream_events", status="PROCESSED")
        dq_reports["stream_events"] = {
            **build_dq_summary(
                source="stream_events",
                input_count=stream_input,
                accepted_count=len(sdf),
                rejected_count=stream_rej,
                duplicate_count=stream_dups,
                reason_counts={"INGESTION_QUARANTINE": stream_rej} if stream_rej else {},
                late_event_count=stream_late,
                affected_partitions=write_res["affected_partitions"],
                schema_version=ct["sources"]["stream_events"].get("schema_version", "1.0"),
            ),
            "cross_run_duplicates_removed": write_res["cross_run_duplicates_removed"],
            "parquet_files_written": len(write_res["files_written"]),
            "compaction": write_res["compaction"],
        }
    else:
        if pending_stream:
            ledger.mark_files_processed(source="stream_events", status="PROCESSED")
        dq_reports["stream_events"] = build_dq_summary(
            source="stream_events",
            input_count=stream_input,
            accepted_count=0,
            rejected_count=stream_rej,
            duplicate_count=stream_dups,
            reason_counts={"INGESTION_QUARANTINE": stream_rej} if stream_rej else {},
            late_event_count=stream_late,
            schema_version=ct["sources"]["stream_events"].get("schema_version", "1.0"),
        )

    totals = {
        "input_records": sum(r["input_records"] for r in dq_reports.values()),
        "accepted_records": sum(r["accepted_records"] for r in dq_reports.values()),
        "rejected_records": sum(r["rejected_records"] for r in dq_reports.values()),
        "duplicate_records": sum(r["duplicate_records"] for r in dq_reports.values()),
        "late_events": sum(r["late_event_count"] for r in dq_reports.values()),
        "all_reconciled": all(r["reconciled"] for r in dq_reports.values()),
    }
    elapsed = round(time.perf_counter() - t0, 4)

    report = {
        "run_id": run_id,
        "engine": "local_pyarrow_pandas",
        "compression": compression,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": elapsed,
        "totals": totals,
        "sources": dq_reports,
        "watermarks": ledger.get_all_watermarks(),
    }

    report_key = f"{lake.zones['metadata']}/quality_reports/{run_id}_dq_report.json"
    lake.put_bytes(
        json.dumps(report, indent=2).encode("utf-8"),
        key=report_key,
        role=role,
        source="dq_report",
        run_id=run_id,
    )
    return report
