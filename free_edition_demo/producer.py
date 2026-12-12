"""Synthetic payment-event producer for the Free Edition demo.

The producer writes contract-compliant JSON files into the Unity Catalog
Volume ``/Volumes/<catalog>/<schema>/landing/batch=<n>``. It replaces the
paid-MSK Kafka producer of the original accelerator: Structured Streaming reads
the same JSON stream from the Volume instead of a Kafka topic.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from .common import LANDING_VOLUME, PAYMENT_SCHEMA, format_event_time

# A fixed demo clock makes batch 1 and batch 2 overlap inside the 5-minute
# velocity window, so the second run visibly reuses the state from the first.
DEMO_ANCHOR = datetime(2026, 12, 12, 10, 0, 0, tzinfo=timezone.utc)

CUSTOMERS = [
    {"customer_id": "cust_1001", "home": "US", "base": 42.0},
    {"customer_id": "cust_1002", "home": "GB", "base": 28.0},
    {"customer_id": "cust_1003", "home": "US", "base": 55.0},
    {"customer_id": "cust_1004", "home": "DE", "base": 70.0},
    {"customer_id": "cust_1005", "home": "CA", "base": 35.0},
    {"customer_id": "cust_1006", "home": "IN", "base": 22.0},
    {"customer_id": "cust_1007", "home": "US", "base": 90.0},
    {"customer_id": "cust_1008", "home": "FR", "base": 60.0},
    {"customer_id": "cust_1009", "home": "US", "base": 40.0},
    {"customer_id": "cust_1010", "home": "MX", "base": 18.0},
    {"customer_id": "cust_1011", "home": "US", "base": 25.0},
    {"customer_id": "cust_1012", "home": "US", "base": 50.0},
]
CUSTOMERS_BY_ID = {customer["customer_id"]: customer for customer in CUSTOMERS}


def _event(
    customer_id: str,
    offset_seconds: int,
    amount: float,
    payment_type: str,
    category: str,
    seq: int,
    batch_id: int,
    dest: str | None = None,
    anchor: datetime = DEMO_ANCHOR,
) -> dict:
    customer = CUSTOMERS_BY_ID[customer_id]
    return {
        "txn_id": f"txn_b{batch_id}_{customer_id[-4:]}_{seq:03d}",
        "customer_id": customer_id,
        "account_id": f"acct_{customer_id.split('_')[1]}_1",
        "event_time": format_event_time(anchor + timedelta(seconds=offset_seconds)),
        "amount": round(amount, 2),
        "payment_type": payment_type,
        "merchant_category": category,
        "origin_country": customer["home"],
        "dest_country": dest or customer["home"],
    }


def generate_batch(
    batch_id: int,
    anchor: datetime = DEMO_ANCHOR,
    include_probes: bool = False,
) -> list[dict]:
    """Return a deterministic, contract-compliant batch of payment events.

    Batch 1 mixes everyday spend with a card-testing burst, an amount spike, a
    high-risk wire and a cross-border look-alike. Batch 2 lands two minutes
    later and adds more events for the same customers, which exercises the
    rolling state from the previous run.
    """
    events: list[dict] = []
    seq = 0

    def add(*args, **kwargs) -> None:
        nonlocal seq
        seq += 1
        events.append(_event(*args, seq=seq, batch_id=batch_id, anchor=anchor, **kwargs))

    if batch_id == 1:
        # Everyday spend.
        add("cust_1001", 0, 42.10, "card_present", "grocery")
        add("cust_1001", 45, 38.50, "card_present", "fuel")
        add("cust_1001", 90, 55.00, "ecommerce", "retail")
        add("cust_1002", 10, 28.40, "card_present", "dining")
        add("cust_1002", 70, 31.20, "card_present", "grocery")
        add("cust_1004", 20, 70.00, "card_present", "utilities")
        add("cust_1006", 35, 22.00, "card_present", "grocery")

        # Card testing: eight tiny cross-border ecommerce payments in seconds.
        for index in range(8):
            add(
                "cust_1003",
                60 + index * 5,
                round(0.99 + index * 0.5, 2),
                "ecommerce",
                "digital_goods",
                dest="GB",
            )

        # Amount spike: 15x the customer's usual ticket.
        add("cust_1005", 30, 525.00, "ecommerce", "electronics")
        # Legit remittance look-alike.
        add("cust_1006", 40, 250.00, "p2p_transfer", "transfer", dest="PH")
        # Account takeover: two large wires to a high-risk country.
        add("cust_1009", 5, 40.00, "card_present", "grocery")
        add("cust_1009", 65, 1800.00, "wire", "transfer", dest="RO")
        add("cust_1009", 70, 2200.00, "wire", "transfer", dest="RO")
        # High-risk wire from a US customer.
        add("cust_1007", 50, 4500.00, "wire", "transfer", dest="NG")
        # Legit travel look-alike.
        add("cust_1008", 15, 60.00, "card_present", "travel", dest="ES")
        add("cust_1008", 120, 48.00, "card_present", "dining", dest="ES")
        # Small in-app purchases: a legitimate burst that should stay APPROVE.
        add("cust_1010", 20, 1.99, "ecommerce", "gaming")
        add("cust_1010", 25, 2.49, "ecommerce", "gaming")
        add("cust_1010", 30, 3.99, "ecommerce", "gaming")
    elif batch_id == 2:
        # The card-testing burst continues: prior state from batch 1 already
        # holds eight hits, so the velocity rule now escalates to BLOCK.
        for index in range(4):
            add(
                "cust_1003",
                120 + index * 5,
                round(0.79 + index * 0.4, 2),
                "ecommerce",
                "digital_goods",
                dest="GB",
            )
        add("cust_1001", 125, 44.00, "card_present", "retail")
        add("cust_1001", 180, 39.00, "card_present", "grocery")
        add("cust_1005", 130, 32.00, "card_present", "dining")
        add("cust_1002", 140, 55.00, "ecommerce", "digital_goods", dest="NL")
        add("cust_1011", 150, 25.00, "card_present", "grocery")
        # Six online purchases from a brand-new customer and destination.
        for index in range(6):
            add(
                "cust_1012",
                150 + index * 8,
                round(30.0 + index * 1.5, 2),
                "ecommerce",
                "retail",
                dest="GB",
            )
        add("cust_1007", 160, 95.00, "card_present", "grocery")
        add("cust_1009", 165, 45.00, "card_present", "retail")
    else:
        raise ValueError(f"batch_id must be 1 or 2, got {batch_id!r}")

    if include_probes:
        # Contract examples of non-payment records; the pipeline must drop them.
        events.append(
            {
                "txn_id": f"txn_b{batch_id}_probe_001",
                "customer_id": "probe_freshness",
                "account_id": "probe",
                "event_time": format_event_time(anchor),
                "amount": 0.0,
                "payment_type": "card_present",
                "merchant_category": "probe",
                "origin_country": "US",
                "dest_country": "US",
            }
        )
    return events


def write_batch(spark, batch_id: int, include_probes: bool = False) -> str:
    """Write one deterministic batch into the landing Volume and return its path."""
    events = generate_batch(batch_id, include_probes=include_probes)
    path = f"{LANDING_VOLUME}/batch={batch_id:04d}"
    frame = spark.createDataFrame(events, schema=PAYMENT_SCHEMA)
    frame.coalesce(1).write.mode("overwrite").json(path)
    return path


def _batch_from_runtime(default: int = 1) -> int:
    """Read the batch number from a Databricks widget or the environment."""
    try:
        from pyspark.dbutils import DBUtils  # type: ignore
        from pyspark.sql import SparkSession

        dbutils = DBUtils(SparkSession.builder.getOrCreate())
        value = dbutils.widgets.get("batch")
    except Exception:
        value = os.environ.get("FRAUD_DEMO_BATCH", str(default))
    return int(value)


def main() -> None:
    """Entry point used by the ``run_producer`` Databricks notebook task."""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    batch_id = _batch_from_runtime()
    path = write_batch(spark, batch_id)
    events = generate_batch(batch_id)
    print(f"batch {batch_id}: wrote {len(events)} events to {path}")
    print("decisions preview:", _decision_preview(events))


def _decision_preview(events: list[dict]) -> dict:
    """Score the batch in memory without Spark, for a quick producer-side check."""
    from .common import fold_event, new_state

    counts: dict[str, int] = {}
    states: dict[str, dict] = {}
    for event in sorted(events, key=lambda item: item["event_time"]):
        state = states.setdefault(event["customer_id"], new_state())
        features, states[event["customer_id"]] = fold_event(state, event)
        counts[features["decision"]] = counts.get(features["decision"], 0) + 1
    return counts
