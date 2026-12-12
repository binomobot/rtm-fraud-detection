"""Unit tests for the Free Edition fraud demo (no Spark session required).

Run with ``pytest tests`` from the repository root. The tests cover the three
areas requested in the task: contract compliance, explainable rule scoring and
the rolling per-customer state aggregation.
"""

from __future__ import annotations

import json
import math
import re
import statistics
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from free_edition_demo import common, producer  # noqa: E402

CONTRACT = json.loads((ROOT / "contracts" / "payment_event.schema.json").read_text())
FIELDS = list(CONTRACT["properties"])
TYPES = {name: spec["type"] for name, spec in CONTRACT["properties"].items()}
SPARK_TO_JSON = {"StringType": "string", "DoubleType": "number"}
ISO_MS = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


def test_spark_schema_matches_contract():
    assert common.PAYMENT_FIELDS == FIELDS
    actual = {
        field.name: SPARK_TO_JSON[type(field.dataType).__name__]
        for field in common.PAYMENT_SCHEMA.fields
    }
    assert actual == TYPES


def test_producer_events_are_strictly_contract_compliant():
    for batch_id in (1, 2):
        events = producer.generate_batch(batch_id)
        assert events, "a demo batch must not be empty"
        for event in events:
            assert list(event) == FIELDS, "no extra or missing fields"
            assert event["customer_id"].startswith("cust_")
            assert event["payment_type"] in common.PAYMENT_TYPES
            assert isinstance(event["amount"], (int, float))
            assert ISO_MS.match(event["event_time"]), event["event_time"]
            assert re.fullmatch(r"[A-Z]{2}", event["origin_country"])
            assert re.fullmatch(r"[A-Z]{2}", event["dest_country"])
            assert datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
        assert len({event["txn_id"] for event in events}) == len(events)


def test_non_payment_probe_records_are_rejected():
    probe = producer.generate_batch(1, include_probes=True)[-1]
    assert probe["customer_id"].startswith("probe")
    assert common.is_payment_event(probe) is False
    assert common.is_payment_event(producer.generate_batch(1)[0]) is True
    warm = {"customer_id": "warm_1", "merchant_category": "retail"}
    marker = {"customer_id": "c1", "merchant_category": "marker"}
    assert common.is_payment_event(warm) is False
    assert common.is_payment_event(marker) is False


def test_normal_spend_is_approved():
    result = common.score_event(
        amount=42.0,
        payment_type="card_present",
        category="grocery",
        dest="US",
        origin="US",
        count_5m=1,
        n=20,
        mean=45.0,
        std=12.0,
        is_new_dest=False,
    )
    assert result["decision"] == "APPROVE"
    assert result["risk_score"] < common.REVIEW_AT


def test_high_risk_wire_is_blocked_with_explainable_reasons():
    result = common.score_event(
        amount=4500.0,
        payment_type="wire",
        category="transfer",
        dest="NG",
        origin="US",
        count_5m=0,
        n=30,
        mean=90.0,
        std=20.0,
        is_new_dest=True,
    )
    assert result["decision"] == "BLOCK"
    assert result["risk_score"] >= common.DECLINE_AT
    assert {"HIGH_RISK_DEST", "NEW_DESTINATION", "GEO_MISMATCH", "PAYMENT_TYPE_WIRE"} <= set(
        result["reason_codes"]
    )


def test_velocity_escalates_monotonically():
    scores = [
        common.score_event(
            1.5, "ecommerce", "digital_goods", "GB", "US", count, 50, 60.0, 20.0, False
        )["risk_score"]
        for count in (0, 3, 5, 10)
    ]
    assert scores == sorted(scores)
    assert scores[1] >= common.REVIEW_AT
    assert scores[-1] >= common.DECLINE_AT


def test_amount_spike_uses_the_customer_profile():
    result = common.score_event(
        amount=900.0,
        payment_type="ecommerce",
        category="electronics",
        dest="CA",
        origin="CA",
        count_5m=0,
        n=25,
        mean=50.0,
        std=10.0,
        is_new_dest=False,
    )
    assert result["amount_z"] >= 8
    assert "AMOUNT_Z_8" in result["reason_codes"]
    assert result["decision"] in ("REVIEW", "BLOCK")
    assert result["risk_score"] >= common.REVIEW_AT


def test_micro_payment_burst_requires_velocity():
    quiet = common.score_event(2.0, "ecommerce", "gaming", "US", "US", 1, 10, 60.0, 20.0, False)
    burst = common.score_event(2.0, "ecommerce", "gaming", "US", "US", 3, 10, 60.0, 20.0, False)
    assert "MICRO_BURST" not in quiet["reason_codes"]
    assert "MICRO_BURST" in burst["reason_codes"]


def test_state_aggregates_velocity_profile_and_destinations():
    state = common.new_state()
    events = producer.generate_batch(1)
    target = [event for event in events if event["customer_id"] == "cust_1003"]

    features = []
    for event in target:
        current, state = common.fold_event(state, event)
        features.append(current)

    assert [item["prior_txn_count_5m"] for item in features] == list(range(len(target)))
    assert state["txn_count_total"] == len(target)
    assert state["last_txn_id"] == target[-1]["txn_id"]
    assert state["version"] == len(target)
    assert state["dests_seen"] == ["GB"]
    assert features[0]["is_new_dest"] is True
    assert all(item["is_new_dest"] is False for item in features[1:])

    amounts = [event["amount"] for event in target]
    assert math.isclose(state["amount_mean"], statistics.fmean(amounts), rel_tol=1e-9)
    expected_std = statistics.pstdev(amounts)
    actual_std = math.sqrt(state["amount_m2"] / state["amount_n"])
    assert math.isclose(actual_std, expected_std, rel_tol=1e-9)


def test_state_carries_over_between_batches_and_escalates():
    state = common.new_state()
    decisions = []
    for event in producer.generate_batch(1):
        if event["customer_id"] == "cust_1003":
            features, state = common.fold_event(state, event)
            decisions.append(features["decision"])

    prior_count = state["txn_count_total"]
    for event in producer.generate_batch(2):
        if event["customer_id"] == "cust_1003":
            features, state = common.fold_event(state, event)
            assert features["prior_txn_count_5m"] >= prior_count
            decisions.append(features["decision"])

    assert "BLOCK" in decisions, "batch 2 must reuse the batch 1 velocity"
    assert state["txn_count_total"] == 12


def test_out_of_order_events_do_not_produce_negative_velocity():
    state = common.new_state()
    later = producer.generate_batch(1)[0]
    earlier = {
        **later,
        "txn_id": "txn_earlier",
        "event_time": "2026-12-12T09:59:00.000Z",
    }
    _, state = common.fold_event(state, later)
    features, _ = common.fold_event(state, earlier)
    assert features["prior_txn_count_5m"] == 0
    assert features["prior_amount_sum_10m"] == 0.0
