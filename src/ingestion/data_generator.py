"""Deterministic synthetic dataset generator for MetroMart Day 07 hackathon.

Generates ONLY synthetic data (synthetic @example.com emails, no real PII or credentials):
- orders_batch.csv (22,000+ rows)
- payments_batch.csv (21,800+ rows)
- inventory_events.csv (6,000+ rows)
- delivery_events.csv (19,000+ rows)
- customer_master.csv (2,500 rows)
- stream_events.json (6,000+ NDJSON events)
"""

from __future__ import annotations

import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from src.common.config import load_pipeline_config, resolve_repo_path

CITIES = [
    "Bengaluru",
    "Mumbai",
    "Delhi",
    "Hyderabad",
    "Chennai",
    "Pune",
    "Kolkata",
    "Ahmedabad",
]
SEGMENTS = ["CONSUMER", "PRIME", "CORPORATE", "WHOLESALE"]
RAW_CHANNELS = ["WEB", "web", "Website", "online", "APP", "mobile_app", "Mobile", "STORE", "pos", "retail"]
RAW_ORDER_STATUSES = [
    "DELIVERED",
    "delivered",
    "Completed",
    "SHIPPED",
    "dispatched",
    "CONFIRMED",
    "PLACED",
    "CANCELLED",
    "canceled",
    "RETURNED",
]
RAW_PAYMENT_STATUSES = ["SETTLED", "paid", "Completed", "PENDING", "FAILED", "REFUNDED"]
PAYMENT_METHODS = ["UPI", "CARD", "NETBANKING", "WALLET", "COD"]
INVENTORY_EVENT_TYPES = ["RESTOCK", "SALE", "RETURN", "ADJUSTMENT", "DAMAGED"]
DELIVERY_STATUSES = [
    "CREATED",
    "PICKED_UP",
    "IN_TRANSIT",
    "OUT_FOR_DELIVERY",
    "DELIVERED",
    "DELAYED",
    "FAILED_ATTEMPT",
    "RETURNED_TO_ORIGIN",
]
LOCATIONS = [f"LOC-{c[:3].upper()}-{i}" for c in CITIES for i in (1, 2)]
STREAM_EVENT_TYPES = [
    "ORDER_CREATED",
    "ORDER_CANCELLED",
    "PAYMENT_CAPTURED",
    "PAYMENT_FAILED",
    "INVENTORY_UPDATED",
    "DELIVERY_UPDATED",
]
PRODUCT_CATEGORIES = [
    ("Electronics", 1200.0, 45000.0),
    ("Grocery", 50.0, 1200.0),
    ("Apparel", 350.0, 5000.0),
    ("Home", 250.0, 8500.0),
    ("Beauty", 120.0, 2800.0),
    ("Sports", 300.0, 12000.0),
]


def _format_mixed_timestamp(dt: datetime, rng: random.Random) -> str:
    style = rng.choices([0, 1, 2, 3], weights=[60, 20, 12, 8], k=1)[0]
    if style == 0:
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    if style == 1:
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    if style == 2:
        return dt.strftime("%d/%m/%Y %H:%M:%S")
    return dt.strftime("%m-%d-%Y %H:%M:%S")


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def generate_synthetic_dataset(
    output_dir: Path | None = None,
    config: dict[str, Any] | None = None,
    include_imperfections: bool = True,
    scale_override: dict[str, int] | None = None,
) -> dict[str, Any]:
    cfg = config or load_pipeline_config()
    dcfg = cfg["dataset"]
    seed = int(dcfg.get("seed", 42))
    rng = random.Random(seed)

    out_dir = Path(output_dir) if output_dir else resolve_repo_path(cfg["storage"]["incoming_root"])
    out_dir.mkdir(parents=True, exist_ok=True)

    counts = {
        "orders": int(dcfg["order_rows"]),
        "payments": int(dcfg["payment_rows"]),
        "inventory_events": int(dcfg["inventory_event_rows"]),
        "delivery_events": int(dcfg["delivery_event_rows"]),
        "customers": int(dcfg["customer_rows"]),
        "products": int(dcfg["product_rows"]),
        "stream_events": int(dcfg["stream_event_rows"]),
    }
    if scale_override:
        counts.update(scale_override)

    start_dt = datetime.fromisoformat(dcfg["start_date"]).replace(tzinfo=timezone.utc)
    end_dt = datetime.fromisoformat(dcfg["end_date"]).replace(tzinfo=timezone.utc) + timedelta(hours=23, minutes=59)
    total_seconds = max(1, int((end_dt - start_dt).total_seconds()))

    # 1. Products catalog (internal lookup)
    products: list[dict[str, Any]] = []
    for i in range(1, counts["products"] + 1):
        cat, low, high = PRODUCT_CATEGORIES[(i - 1) % len(PRODUCT_CATEGORIES)]
        base_price = round(rng.uniform(low, high), 2)
        products.append(
            {
                "product_id": f"PROD-{i:04d}",
                "category": cat,
                "base_price": base_price,
            }
        )

    # 2. customer_master.csv (synthetic emails treated as PII)
    customers: list[dict[str, Any]] = []
    customer_ids: list[str] = []
    for i in range(1, counts["customers"] + 1):
        cid = f"CUST-{i:05d}"
        customer_ids.append(cid)
        customers.append(
            {
                "customer_id": cid,
                "city": rng.choice(CITIES),
                "customer_segment": rng.choices(SEGMENTS, weights=[55, 25, 12, 8], k=1)[0],
                "email": f"synthetic.user.{i:05d}@example.com",
            }
        )
    if include_imperfections and len(customers) >= 50:
        # Duplicate customer rows & one bad row
        customers.append(dict(customers[5]))
        customers.append(
            {"customer_id": "", "city": "Mumbai", "customer_segment": "CONSUMER", "email": "missing.id@example.com"}
        )
    _write_csv(
        out_dir / "customer_master.csv",
        ["customer_id", "city", "customer_segment", "email"],
        customers,
    )

    # 3. orders_batch.csv (target 20,000+ unique valid + duplicates + bad rows)
    n_target_orders = counts["orders"]
    dup_n = int(n_target_orders * 0.025) if include_imperfections else 0
    bad_n = max(10, int(n_target_orders * 0.008)) if include_imperfections else 0
    unique_n = max(1, n_target_orders - dup_n - bad_n)

    orders: list[dict[str, Any]] = []
    valid_order_refs: list[dict[str, Any]] = []
    for i in range(1, unique_n + 1):
        oid = f"ORD-{i:06d}"
        cid = rng.choice(customer_ids)
        prod = rng.choice(products)
        channel = rng.choice(RAW_CHANNELS) if include_imperfections else rng.choice(["WEB", "MOBILE_APP", "STORE"])
        odt = start_dt + timedelta(seconds=rng.randint(0, total_seconds))
        qty = rng.choices([1, 2, 3, 4, 5, 6], weights=[40, 26, 15, 9, 6, 4], k=1)[0]
        unit_price = round(prod["base_price"] * rng.uniform(0.95, 1.05), 2)
        gross = qty * unit_price
        discount = round(gross * rng.choices([0.0, 0.05, 0.10, 0.15, 0.20], weights=[45, 20, 18, 12, 5], k=1)[0], 2)
        status = (
            rng.choices(
                RAW_ORDER_STATUSES,
                weights=[32, 12, 10, 10, 8, 8, 6, 5, 4, 5],
                k=1,
            )[0]
            if include_imperfections
            else "DELIVERED"
        )
        row = {
            "order_id": oid,
            "customer_id": cid,
            "product_id": prod["product_id"],
            "channel": channel,
            "order_timestamp": _format_mixed_timestamp(odt, rng) if include_imperfections else odt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "quantity": qty,
            "unit_price": f"{unit_price:.2f}",
            "discount": f"{discount:.2f}",
            "order_status": status,
        }
        orders.append(row)
        valid_order_refs.append(
            {
                "order_id": oid,
                "order_dt": odt,
                "net_amount": round(gross - discount, 2),
                "product_id": prod["product_id"],
                "order_status": status,
            }
        )

    # Inject duplicate orders (later status update version so deterministic winner rule is exercised!)
    for idx in range(dup_n):
        orig = dict(orders[idx % unique_n])
        if idx % 2 == 0:
            # Newer update for same order_id should win deterministically
            orig["order_timestamp"] = (end_dt - timedelta(minutes=idx % 120)).strftime("%Y-%m-%dT%H:%M:%SZ")
            orig["order_status"] = "DELIVERED"
        orders.append(orig)

    # Inject bad order rows (missing key, invalid date, negative qty, negative price, discount > gross, invalid status)
    bad_templates = [
        {"order_id": "", "customer_id": customer_ids[0], "product_id": "PROD-0001", "channel": "WEB", "order_timestamp": "2026-12-10T10:00:00Z", "quantity": 1, "unit_price": "100.00", "discount": "0.00", "order_status": "PLACED"},
        {"order_id": "ORD-BAD-DATE", "customer_id": customer_ids[0], "product_id": "PROD-0001", "channel": "WEB", "order_timestamp": "not-a-timestamp", "quantity": 1, "unit_price": "100.00", "discount": "0.00", "order_status": "PLACED"},
        {"order_id": "ORD-BAD-QTY", "customer_id": customer_ids[0], "product_id": "PROD-0001", "channel": "WEB", "order_timestamp": "2026-12-10T10:00:00Z", "quantity": -3, "unit_price": "100.00", "discount": "0.00", "order_status": "PLACED"},
        {"order_id": "ORD-BAD-PRICE", "customer_id": customer_ids[0], "product_id": "PROD-0001", "channel": "APP", "order_timestamp": "2026-12-10T10:00:00Z", "quantity": 2, "unit_price": "-50.00", "discount": "0.00", "order_status": "PLACED"},
        {"order_id": "ORD-BAD-DISC", "customer_id": customer_ids[0], "product_id": "PROD-0001", "channel": "STORE", "order_timestamp": "2026-12-10T10:00:00Z", "quantity": 1, "unit_price": "100.00", "discount": "250.00", "order_status": "CONFIRMED"},
        {"order_id": "ORD-BAD-STAT", "customer_id": customer_ids[0], "product_id": "PROD-0001", "channel": "WEB", "order_timestamp": "2026-12-10T10:00:00Z", "quantity": 1, "unit_price": "100.00", "discount": "0.00", "order_status": "MYSTERY_STATE"},
    ]
    for b in range(bad_n):
        row = dict(bad_templates[b % len(bad_templates)])
        if row["order_id"]:
            row["order_id"] = f"{row['order_id']}-{b:04d}"
        orders.append(row)

    rng.shuffle(orders)
    _write_csv(
        out_dir / "orders_batch.csv",
        [
            "order_id",
            "customer_id",
            "product_id",
            "channel",
            "order_timestamp",
            "quantity",
            "unit_price",
            "discount",
            "order_status",
        ],
        orders,
    )

    # 4. payments_batch.csv (includes intentional unpaid orders, unmatched payments, amount mismatches)
    n_pay = counts["payments"]
    unpaid_skip = max(1, int(len(valid_order_refs) * 0.03))
    matched_refs = valid_order_refs[:-unpaid_skip] if len(valid_order_refs) > unpaid_skip else valid_order_refs
    payments: list[dict[str, Any]] = []
    for idx, ref in enumerate(matched_refs[: max(1, n_pay - 200)], start=1):
        pdt = ref["order_dt"] + timedelta(minutes=rng.randint(1, 240))
        amt = ref["net_amount"]
        # Inject ~2% amount mismatch for reconciliation testing
        if include_imperfections and idx % 50 == 0:
            amt = round(max(0.0, amt - rng.uniform(10.0, 120.0)), 2)
        payments.append(
            {
                "payment_id": f"PAY-{idx:06d}",
                "order_id": ref["order_id"],
                "payment_timestamp": _format_mixed_timestamp(pdt, rng) if include_imperfections else pdt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "payment_amount": f"{amt:.2f}",
                "payment_status": rng.choices(RAW_PAYMENT_STATUSES, weights=[50, 18, 12, 8, 7, 5], k=1)[0] if include_imperfections else "SETTLED",
                "payment_method": rng.choice(PAYMENT_METHODS),
            }
        )
    if include_imperfections:
        # Unmatched payments (orphan order_ids)
        for u in range(1, min(61, max(2, n_pay // 200))):
            pdt = start_dt + timedelta(seconds=rng.randint(0, total_seconds))
            payments.append(
                {
                    "payment_id": f"PAY-ORPHAN-{u:04d}",
                    "order_id": f"ORD-UNKNOWN-{u:04d}",
                    "payment_timestamp": pdt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "payment_amount": f"{round(rng.uniform(200, 3500), 2):.2f}",
                    "payment_status": "SETTLED",
                    "payment_method": rng.choice(PAYMENT_METHODS),
                }
            )
        # Duplicate payments
        for d in range(min(80, len(payments))):
            payments.append(dict(payments[d]))
        # Bad payments
        payments.append({"payment_id": "", "order_id": "ORD-000001", "payment_timestamp": "2026-12-11T09:00:00Z", "payment_amount": "100.00", "payment_status": "SETTLED", "payment_method": "UPI"})
        payments.append({"payment_id": "PAY-BAD-AMT", "order_id": "ORD-000001", "payment_timestamp": "2026-12-11T09:00:00Z", "payment_amount": "-45.00", "payment_status": "SETTLED", "payment_method": "CARD"})
    rng.shuffle(payments)
    _write_csv(
        out_dir / "payments_batch.csv",
        ["payment_id", "order_id", "payment_timestamp", "payment_amount", "payment_status", "payment_method"],
        payments,
    )

    # 5. inventory_events.csv
    inv_events: list[dict[str, Any]] = []
    for i in range(1, counts["inventory_events"] + 1):
        edt = start_dt + timedelta(seconds=rng.randint(0, total_seconds))
        etype = rng.choice(INVENTORY_EVENT_TYPES)
        if etype in ("RESTOCK", "RETURN"):
            delta = rng.randint(5, 120)
        elif etype in ("SALE", "DAMAGED"):
            delta = -rng.randint(1, 20)
        else:
            delta = rng.randint(-10, 10)
        inv_events.append(
            {
                "event_id": f"INV-{i:06d}",
                "product_id": rng.choice(products)["product_id"],
                "event_timestamp": _format_mixed_timestamp(edt, rng) if include_imperfections else edt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "location_id": rng.choice(LOCATIONS),
                "stock_change": delta,
                "event_type": etype,
            }
        )
    if include_imperfections and len(inv_events) >= 30:
        for d in range(25):
            inv_events.append(dict(inv_events[d]))
        inv_events.append({"event_id": "INV-BAD-TYPE", "product_id": "PROD-0001", "event_timestamp": "2026-12-12T08:00:00Z", "location_id": LOCATIONS[0], "stock_change": 5, "event_type": "TELEPORTED"})
        inv_events.append({"event_id": "", "product_id": "PROD-0001", "event_timestamp": "2026-12-12T08:00:00Z", "location_id": LOCATIONS[0], "stock_change": 5, "event_type": "RESTOCK"})
    rng.shuffle(inv_events)
    _write_csv(
        out_dir / "inventory_events.csv",
        ["event_id", "product_id", "event_timestamp", "location_id", "stock_change", "event_type"],
        inv_events,
    )

    # 6. delivery_events.csv (leave ~10-12% of orders without delivery events for Query 5!)
    del_events: list[dict[str, Any]] = []
    sample_n = min(counts["delivery_events"], int(len(valid_order_refs) * 0.88))
    for i, ref in enumerate(valid_order_refs[:sample_n], start=1):
        delay_hrs = rng.choices([2, 12, 24, 48, 72, 120, 192], weights=[15, 22, 24, 16, 12, 7, 4], k=1)[0]
        ddt = ref["order_dt"] + timedelta(hours=delay_hrs)
        if ddt > end_dt + timedelta(hours=6):
            ddt = end_dt
        del_events.append(
            {
                "event_id": f"DEL-{i:06d}",
                "order_id": ref["order_id"],
                "event_timestamp": _format_mixed_timestamp(ddt, rng) if include_imperfections else ddt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "delivery_status": rng.choices(
                    DELIVERY_STATUSES, weights=[8, 9, 14, 10, 44, 7, 4, 4], k=1
                )[0],
                "location_id": rng.choice(LOCATIONS),
            }
        )
    if include_imperfections and len(del_events) >= 40:
        for d in range(30):
            del_events.append(dict(del_events[d]))
        del_events.append({"event_id": "DEL-BAD-DATE", "order_id": "ORD-000001", "event_timestamp": "99/99/2026", "delivery_status": "DELAYED", "location_id": LOCATIONS[0]})
    rng.shuffle(del_events)
    _write_csv(
        out_dir / "delivery_events.csv",
        ["event_id", "order_id", "event_timestamp", "delivery_status", "location_id"],
        del_events,
    )

    # 7. stream_events.json (NDJSON with 6,000+ events including duplicates, late events, malformed JSON)
    stream_lines: list[str] = []
    n_stream = counts["stream_events"]
    base_stream_start = end_dt - timedelta(days=3)
    stream_valid_objs: list[dict[str, Any]] = []
    for i in range(1, n_stream - (140 if include_imperfections else 0) + 1):
        ev_type = rng.choice(STREAM_EVENT_TYPES)
        # Cluster events into 5-min windows so Extension A windowing is rich
        ev_time = base_stream_start + timedelta(seconds=rng.randint(0, 3 * 24 * 3600))
        ingest_delay_sec = rng.randint(2, 180)
        # Inject ~5% late events (arriving 4 to 10 days after event_time)
        if include_imperfections and i % 20 == 0:
            ev_time = end_dt - timedelta(days=rng.randint(4, 10), hours=rng.randint(0, 12))
            ingest_time = end_dt + timedelta(minutes=rng.randint(1, 30))
        else:
            ingest_time = ev_time + timedelta(seconds=ingest_delay_sec)

        payload: dict[str, Any] = {
            "order_id": f"ORD-{rng.randint(1, unique_n):06d}",
            "amount": round(rng.uniform(100.0, 12000.0), 2),
            "channel": rng.choice(["WEB", "MOBILE_APP", "STORE"]),
            "city": rng.choice(CITIES),
        }
        if ev_type == "INVENTORY_UPDATED":
            payload = {"product_id": rng.choice(products)["product_id"], "location_id": rng.choice(LOCATIONS), "stock_change": rng.randint(-10, 50)}
        elif ev_type == "DELIVERY_UPDATED":
            payload = {"order_id": f"ORD-{rng.randint(1, unique_n):06d}", "delivery_status": rng.choice(DELIVERY_STATUSES), "location_id": rng.choice(LOCATIONS)}

        obj = {
            "event_id": f"EVT-{i:06d}",
            "event_type": ev_type,
            "event_time": ev_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "ingestion_time": ingest_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "payload": payload,
        }
        stream_valid_objs.append(obj)
        stream_lines.append(json.dumps(obj))

    if include_imperfections and stream_valid_objs:
        # Duplicate stream event replays
        for d in range(min(90, len(stream_valid_objs))):
            stream_lines.append(json.dumps(stream_valid_objs[d]))
        # Malformed JSON lines
        stream_lines.extend(
            [
                "{not valid json line",
                '{"event_id": "EVT-TRUNC"',
                "PLAIN_TEXT_CORRUPT_EVENT",
            ]
        )
        # Missing event_id, invalid timestamp, unknown event_type, missing payload
        stream_lines.extend(
            [
                json.dumps({"event_id": "", "event_type": "ORDER_CREATED", "event_time": "2026-12-27T10:00:00Z", "ingestion_time": "2026-12-27T10:00:05Z", "payload": {"amount": 10}}),
                json.dumps({"event_id": "EVT-BAD-TS", "event_type": "ORDER_CREATED", "event_time": "INVALID_TS", "ingestion_time": "2026-12-27T10:00:05Z", "payload": {"amount": 10}}),
                json.dumps({"event_id": "EVT-BAD-TYPE", "event_type": "UNKNOWN_EVENT", "event_time": "2026-12-27T10:00:00Z", "ingestion_time": "2026-12-27T10:00:05Z", "payload": {"amount": 10}}),
                json.dumps({"event_id": "EVT-NO-PAYLOAD", "event_type": "PAYMENT_CAPTURED", "event_time": "2026-12-27T10:00:00Z", "ingestion_time": "2026-12-27T10:00:05Z"}),
            ]
        )
        # Pad remaining up to exact requested stream count if needed
        while len(stream_lines) < n_stream:
            k = len(stream_lines) + 1
            ev_t = base_stream_start + timedelta(seconds=rng.randint(0, 3 * 24 * 3600))
            stream_lines.append(
                json.dumps(
                    {
                        "event_id": f"EVT-EXTRA-{k:06d}",
                        "event_type": "ORDER_CREATED",
                        "event_time": ev_t.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "ingestion_time": (ev_t + timedelta(seconds=15)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "payload": {"order_id": f"ORD-{rng.randint(1, unique_n):06d}", "amount": round(rng.uniform(100, 3000), 2), "channel": "WEB", "city": "Bengaluru"},
                    }
                )
            )

    stream_path = out_dir / "stream_events.json"
    with stream_path.open("w", encoding="utf-8") as fh:
        fh.write("\n".join(stream_lines) + "\n")

    return {
        "output_dir": str(out_dir),
        "seed": seed,
        "include_imperfections": include_imperfections,
        "row_counts": {
            "orders_batch.csv": len(orders),
            "payments_batch.csv": len(payments),
            "inventory_events.csv": len(inv_events),
            "delivery_events.csv": len(del_events),
            "customer_master.csv": len(customers),
            "stream_events.json": len(stream_lines),
        },
        "files": {
            "orders": str(out_dir / "orders_batch.csv"),
            "payments": str(out_dir / "payments_batch.csv"),
            "inventory_events": str(out_dir / "inventory_events.csv"),
            "delivery_events": str(out_dir / "delivery_events.csv"),
            "customer_master": str(out_dir / "customer_master.csv"),
            "stream_events": str(stream_path),
        },
    }
