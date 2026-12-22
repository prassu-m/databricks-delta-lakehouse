"""Pure Python CDC and data quality rules.

These rules mirror the PySpark transformations so the core logic can be unit
tested locally without a Databricks workspace.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any

VALID_OPERATIONS = {"upsert", "delete"}
VALID_STATUSES = {"created", "paid", "shipped", "completed", "cancelled"}


def validate_event(event: Mapping[str, Any]) -> list[str]:
    """Return validation errors for one order event."""
    errors: list[str] = []

    if not event.get("order_id"):
        errors.append("missing order_id")
    if not event.get("customer_id"):
        errors.append("missing customer_id")
    if event.get("operation") not in VALID_OPERATIONS:
        errors.append("invalid operation")
    if event.get("status") not in VALID_STATUSES:
        errors.append("invalid status")

    amount = event.get("amount")
    if amount is None:
        errors.append("missing amount")
    elif amount < 0:
        errors.append("negative amount")

    if not event.get("order_date"):
        errors.append("missing order_date")
    if not event.get("event_timestamp"):
        errors.append("missing event_timestamp")

    return errors


def _event_sort_key(event: Mapping[str, Any]) -> tuple[datetime, int]:
    timestamp = event.get("event_timestamp")
    if isinstance(timestamp, str):
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    elif isinstance(timestamp, datetime):
        parsed = timestamp
    else:
        parsed = datetime.min

    sequence = event.get("sequence", 0)
    return parsed, int(sequence or 0)


def latest_valid_events(events: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Keep the newest valid event per order, excluding final deletes."""
    latest: dict[str, Mapping[str, Any]] = {}

    for event in events:
        if validate_event(event):
            continue
        order_id = str(event["order_id"])
        current = latest.get(order_id)
        if current is None or _event_sort_key(event) > _event_sort_key(current):
            latest[order_id] = event

    return [
        dict(event)
        for _, event in sorted(latest.items())
        if event.get("operation") != "delete"
    ]
