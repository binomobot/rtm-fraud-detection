"""Shared schema, explainable rules and rolling-state maths for the Free Edition demo.

The module is pure Python plus PySpark schema types so the same code can be
unit-tested locally and imported by the serverless pipeline. It intentionally
mirrors the semantics of ``diy/notebooks/resources/rtm_fraud_core.py``:
features are computed *before* the payment is folded into the per-customer
state, the amount profile uses Welford's online algorithm, and the rules emit
human-readable reason codes.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone

from pyspark.sql import types as T

# --- Contract: contracts/payment_event.schema.json -------------------------------------------
PAYMENT_SCHEMA = T.StructType(
    [
        T.StructField("txn_id", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("account_id", T.StringType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("amount", T.DoubleType()),
        T.StructField("payment_type", T.StringType()),
        T.StructField("merchant_category", T.StringType()),
        T.StructField("origin_country", T.StringType()),
        T.StructField("dest_country", T.StringType()),
    ]
)
PAYMENT_FIELDS = [field.name for field in PAYMENT_SCHEMA.fields]
PAYMENT_TYPES = ("card_present", "ecommerce", "p2p_transfer", "wire", "ach")

# --- Risk constants (kept aligned with the original DIY accelerator) -------------------------
HIGH_RISK_COUNTRIES = {"NG", "RO", "UA", "VN", "KH", "BR", "HK", "AE", "TR", "PH"}
DEFAULT_BASELINE = (60.0, 30.0)  # (mean, std) until a customer has 5 payments
DECLINE_AT = 70
REVIEW_AT = 40
WINDOW_5M_MS = 5 * 60 * 1000
WINDOW_10M_MS = 10 * 60 * 1000
DECISIONS = ("APPROVE", "REVIEW", "BLOCK")

# --- Unity Catalog object names ---------------------------------------------------------------
CATALOG = "workspace"
SCHEMA = "fraud_detection"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_events"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_scored_events"
GOLD_TABLE = f"{CATALOG}.{SCHEMA}.gold_decisions"
STATE_TABLE = f"{CATALOG}.{SCHEMA}.customer_state"
STAGING_TABLE = f"{CATALOG}.{SCHEMA}._scored_staging"
LANDING_VOLUME = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
CHECKPOINT_ROOT = f"{LANDING_VOLUME}/_checkpoints"


def parse_event_ms(value: str) -> int:
    """Convert an ISO-8601 UTC timestamp to epoch milliseconds."""
    cleaned = value.strip().replace("Z", "+00:00")
    parsed = datetime.fromisoformat(cleaned)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def format_event_time(value: datetime) -> str:
    """Format a datetime as the millisecond ISO-8601 string required by the contract."""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def is_payment_event(record: dict) -> bool:
    """Drop non-payment freshness/benchmark records as defined by the contract.

    A record is not a payment when the customer id starts with ``probe``/``warm_``
    or the merchant category is ``probe``/``marker``.
    """
    customer_id = (record.get("customer_id") or "").strip()
    category = (record.get("merchant_category") or "").strip().lower()
    if customer_id.startswith("probe") or customer_id.startswith("warm_"):
        return False
    return category not in {"probe", "marker"}


def amount_z(amount: float, n: int, mean: float, std: float) -> float:
    """Return the amount z-score, using the cold-start baseline until n >= 5."""
    if not n or n < 5:
        mean, std = DEFAULT_BASELINE
    safe_mean = float(mean or 0.0)
    safe_std = max(float(std or 0.0), 0.25 * safe_mean, 1.0)
    return (float(amount or 0.0) - safe_mean) / safe_std


def score_event(
    amount: float,
    payment_type: str,
    category: str,
    dest: str,
    origin: str,
    count_5m: int,
    n: int,
    mean: float,
    std: float,
    is_new_dest: bool,
) -> dict:
    """Apply the explainable rules and return score, reasons, z-score and decision.

    The score is a capped sum of independent risk points, so every decision can
    be explained by the list of reason codes attached to it.
    """
    points = 0
    reasons: list[str] = []
    z_score = amount_z(amount, n, mean, std)
    cross_border = bool(dest) and bool(origin) and dest != origin

    if count_5m >= 10:
        points += 50
        reasons.append("VELOCITY_10_5M")
    elif count_5m >= 5:
        points += 35
        reasons.append("VELOCITY_5_5M")
    elif count_5m >= 3:
        points += 15
        reasons.append("VELOCITY_3_5M")

    if 0 < amount <= 5 and count_5m >= 3:
        points += 25
        reasons.append("MICRO_BURST")

    if z_score >= 8:
        points += 45
        reasons.append("AMOUNT_Z_8")
    elif z_score >= 4:
        points += 25
        reasons.append("AMOUNT_Z_4")
    elif z_score >= 2.5:
        points += 10
        reasons.append("AMOUNT_Z_2_5")

    if is_new_dest and dest and dest != origin:
        points += 20
        reasons.append("NEW_DESTINATION")
    if cross_border:
        points += 10
        reasons.append("GEO_MISMATCH")
    if dest in HIGH_RISK_COUNTRIES:
        points += 30
        reasons.append("HIGH_RISK_DEST")

    type_points = {"wire": 10, "p2p_transfer": 8, "ecommerce": 3}.get(payment_type, 0)
    if type_points:
        points += type_points
        reasons.append(f"PAYMENT_TYPE_{payment_type.upper()}")

    category_points = {
        "gift_cards": 15,
        "crypto": 15,
        "electronics": 8,
        "jewelry": 8,
    }.get(category, 0)
    if category_points:
        points += category_points
        reasons.append(f"MERCHANT_{category.upper()}")

    risk_score = min(points, 100)
    return {
        "rule_score": points,
        "risk_score": risk_score,
        "amount_z": float(z_score),
        "reason_codes": reasons,
        "decision": decision_for(risk_score),
        "is_cross_border": cross_border,
    }


def decision_for(score: int) -> str:
    """Map a 0-100 risk score to the three-way decision."""
    if score >= DECLINE_AT:
        return "BLOCK"
    if score >= REVIEW_AT:
        return "REVIEW"
    return "APPROVE"


# --- Per-customer rolling state --------------------------------------------------------------
def new_state() -> dict:
    """Create an empty state for a customer that has never been seen."""
    return {
        "txn_count_total": 0,
        "amount_n": 0,
        "amount_mean": 0.0,
        "amount_m2": 0.0,
        "recent_events": [],
        "dests_seen": [],
        "last_event_ms": 0,
        "last_txn_id": "",
        "version": 0,
    }


def state_from_dicts(
    txn_count_total: int = 0,
    amount_n: int = 0,
    amount_mean: float = 0.0,
    amount_m2: float = 0.0,
    recent_events: list[dict] | None = None,
    dests_seen: list[str] | None = None,
    last_event_ms: int = 0,
    last_txn_id: str = "",
    version: int = 0,
) -> dict:
    """Build a state dict from scalar values (used when hydrating a Delta row)."""
    return {
        "txn_count_total": int(txn_count_total or 0),
        "amount_n": int(amount_n or 0),
        "amount_mean": float(amount_mean or 0.0),
        "amount_m2": float(amount_m2 or 0.0),
        "recent_events": [
            {"event_ms": int(item["event_ms"]), "amount": float(item["amount"])}
            for item in (recent_events or [])
        ],
        "dests_seen": [str(item) for item in (dests_seen or [])],
        "last_event_ms": int(last_event_ms or 0),
        "last_txn_id": last_txn_id or "",
        "version": int(version or 0),
    }


def fold_event(state: dict, event: dict) -> tuple[dict, dict]:
    """Score one payment against the prior state, then fold it into the state.

    Returns ``(features, new_state)``. Features are deliberately computed from
    the state *before* the current payment so a payment cannot explain itself
    (e.g. the first payment of a burst has a velocity of zero).
    """
    event_ms = parse_event_ms(event["event_time"])
    amount = float(event.get("amount") or 0.0)

    recent = [
        item
        for item in state["recent_events"]
        if 0 <= event_ms - item["event_ms"] <= WINDOW_10M_MS
    ]
    count_5m = sum(
        1 for item in recent if 0 <= event_ms - item["event_ms"] <= WINDOW_5M_MS
    )
    sum_10m = sum(item["amount"] for item in recent)

    n = int(state["amount_n"])
    mean = float(state["amount_mean"])
    std = math.sqrt(state["amount_m2"] / n) if n > 1 else 0.0
    dest = (event.get("dest_country") or "").strip()
    origin = (event.get("origin_country") or "").strip()
    is_new_dest = bool(dest) and dest not in set(state["dests_seen"])

    rules = score_event(
        amount=amount,
        payment_type=event.get("payment_type") or "",
        category=event.get("merchant_category") or "",
        dest=dest,
        origin=origin,
        count_5m=count_5m,
        n=n,
        mean=mean,
        std=std,
        is_new_dest=is_new_dest,
    )
    features = {
        "prior_txn_count_5m": count_5m,
        "prior_amount_sum_10m": float(sum_10m),
        "prior_amount_n": n,
        "prior_amount_mean": mean if n else 0.0,
        "prior_amount_std": std,
        "is_new_dest": is_new_dest,
        **rules,
    }

    # Welford update keeps a numerically stable mean/variance per customer.
    n1 = n + 1
    delta = amount - mean
    mean1 = mean + delta / n1
    m2 = float(state["amount_m2"]) + delta * (amount - mean1)
    dests = list(state["dests_seen"])
    if is_new_dest:
        dests.append(dest)
    updated = {
        "txn_count_total": int(state["txn_count_total"]) + 1,
        "amount_n": n1,
        "amount_mean": mean1,
        "amount_m2": m2,
        "recent_events": recent + [{"event_ms": event_ms, "amount": amount}],
        "dests_seen": dests,
        "last_event_ms": max(int(state["last_event_ms"]), event_ms),
        "last_txn_id": event["txn_id"],
        "version": int(state["version"]) + 1,
    }
    return features, updated
