"""Strict event schemas, validators, and PySpark StructType builders.

Shared by the Python producer, unit tests, local demo pipeline, and PySpark
Structured Streaming jobs so schema enforcement stays single-sourced.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

VALID_CLICKSTREAM_ACTIONS = frozenset({"view", "click", "add_to_cart", "remove_from_cart", "purchase"})
VALID_DEVICES = frozenset({"desktop", "mobile", "tablet"})
VALID_MARKET_SIDES = frozenset({"buy", "sell"})
SUPPORTED_SCHEMA_VERSION = 1


def _parse_iso_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    normalized = value.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def validate_clickstream_payload(raw_payload: str) -> tuple[dict[str, Any] | None, str | None]:
    """Parse and strictly validate a raw clickstream JSON event.

    Returns ``(normalized_event, None)`` when valid or ``(None, error_reason)``
    for corrupt/schema-mismatched payloads routed to the Dead-Letter Queue.
    """
    try:
        data = json.loads(raw_payload)
    except (json.JSONDecodeError, TypeError):
        return None, "malformed_json"

    if not isinstance(data, dict):
        return None, "payload_not_object"

    required_strings = ("event_id", "user_id", "session_id", "product_id", "category", "action", "timestamp")
    for field in required_strings:
        value = data.get(field)
        if not isinstance(value, str) or not value.strip():
            return None, f"missing_or_invalid_{field}"

    event_dt = _parse_iso_timestamp(data["timestamp"])
    if event_dt is None:
        return None, "invalid_timestamp_format"

    action = data["action"].strip().lower()
    if action not in VALID_CLICKSTREAM_ACTIONS:
        return None, "invalid_action"

    price = data.get("price")
    if not _is_number(price) or float(price) <= 0:
        return None, "invalid_price"

    quantity = data.get("quantity", 1)
    if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
        return None, "invalid_quantity"

    device = str(data.get("device", "unknown")).strip().lower()
    if device not in VALID_DEVICES:
        return None, "invalid_device"

    schema_version = data.get("schema_version", SUPPORTED_SCHEMA_VERSION)
    if schema_version != SUPPORTED_SCHEMA_VERSION:
        return None, "unsupported_schema_version"

    normalized = {
        "event_id": data["event_id"].strip(),
        "event_type": "clickstream",
        "timestamp": event_dt.isoformat(),
        "event_ts": event_dt,
        "user_id": data["user_id"].strip(),
        "session_id": data["session_id"].strip(),
        "product_id": data["product_id"].strip(),
        "category": data["category"].strip(),
        "action": action,
        "price": round(float(price), 2),
        "quantity": quantity,
        "device": device,
        "country": str(data.get("country", "UNKNOWN")).strip().upper() or "UNKNOWN",
        "referrer": str(data.get("referrer", "direct")).strip().lower() or "direct",
        "schema_version": schema_version,
    }
    return normalized, None


def validate_market_payload(raw_payload: str) -> tuple[dict[str, Any] | None, str | None]:
    """Parse and strictly validate a raw market tick JSON event.

    Returns ``(normalized_event, None)`` when valid or ``(None, error_reason)``
    for corrupt/schema-mismatched payloads routed to the Dead-Letter Queue.
    """
    try:
        data = json.loads(raw_payload)
    except (json.JSONDecodeError, TypeError):
        return None, "malformed_json"

    if not isinstance(data, dict):
        return None, "payload_not_object"

    required_strings = ("event_id", "symbol", "exchange", "side", "timestamp")
    for field in required_strings:
        value = data.get(field)
        if not isinstance(value, str) or not value.strip():
            return None, f"missing_or_invalid_{field}"

    event_dt = _parse_iso_timestamp(data["timestamp"])
    if event_dt is None:
        return None, "invalid_timestamp_format"

    side = data["side"].strip().lower()
    if side not in VALID_MARKET_SIDES:
        return None, "invalid_side"

    price = data.get("price")
    volume = data.get("volume")
    bid = data.get("bid")
    ask = data.get("ask")

    if not _is_number(price) or float(price) <= 0:
        return None, "invalid_price"
    if not _is_number(volume) or float(volume) <= 0:
        return None, "invalid_volume"
    if not _is_number(bid) or float(bid) <= 0:
        return None, "invalid_bid"
    if not _is_number(ask) or float(ask) < float(bid):
        return None, "invalid_ask_spread"

    schema_version = data.get("schema_version", SUPPORTED_SCHEMA_VERSION)
    if schema_version != SUPPORTED_SCHEMA_VERSION:
        return None, "unsupported_schema_version"

    normalized = {
        "event_id": data["event_id"].strip(),
        "event_type": "market",
        "timestamp": event_dt.isoformat(),
        "event_ts": event_dt,
        "symbol": data["symbol"].strip().upper(),
        "exchange": data["exchange"].strip().upper(),
        "price": round(float(price), 4),
        "volume": round(float(volume), 4),
        "bid": round(float(bid), 4),
        "ask": round(float(ask), 4),
        "side": side,
        "schema_version": schema_version,
    }
    return normalized, None


def get_clickstream_spark_schema():
    """Return the strict PySpark StructType for clickstream JSON events."""
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    return StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("event_type", StringType(), True),
            StructField("timestamp", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("session_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("category", StringType(), False),
            StructField("action", StringType(), False),
            StructField("price", DoubleType(), False),
            StructField("quantity", IntegerType(), False),
            StructField("device", StringType(), True),
            StructField("country", StringType(), True),
            StructField("referrer", StringType(), True),
            StructField("schema_version", IntegerType(), False),
        ]
    )


def get_market_spark_schema():
    """Return the strict PySpark StructType for market tick JSON events."""
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    return StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("event_type", StringType(), True),
            StructField("timestamp", StringType(), False),
            StructField("symbol", StringType(), False),
            StructField("exchange", StringType(), False),
            StructField("price", DoubleType(), False),
            StructField("volume", DoubleType(), False),
            StructField("bid", DoubleType(), False),
            StructField("ask", DoubleType(), False),
            StructField("side", StringType(), False),
            StructField("schema_version", IntegerType(), False),
        ]
    )
