"""Data quality contracts for Bronze -> Silver medallion promotion & dead-letter quarantine."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class ContractViolation:
    event_id: str
    rule: str
    detail: str


def validate_batch(
    events: list[dict[str, Any]],
    seen_ids: set[str],
    max_ts: float,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, int]]:
    clean: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    rule_counts: dict[str, int] = {"null_field": 0, "negative_amount": 0, "duplicate_id": 0, "future_timestamp": 0}

    for ev in events:
        eid = str(ev.get("event_id") or "")
        uid = ev.get("user_id")
        amt = ev.get("amount")
        ts = ev.get("event_ts")

        if not eid or not uid or not ev.get("region"):
            rule_counts["null_field"] += 1
            quarantine.append({**ev, "violation_rule": "null_field"})
            continue
        if eid in seen_ids:
            rule_counts["duplicate_id"] += 1
            quarantine.append({**ev, "violation_rule": "duplicate_id"})
            continue
        if amt is None or float(amt) <= 0.0:
            rule_counts["negative_amount"] += 1
            quarantine.append({**ev, "violation_rule": "negative_amount"})
            continue
        if ts is None or float(ts) > max_ts + 60.0:
            rule_counts["future_timestamp"] += 1
            quarantine.append({**ev, "violation_rule": "future_timestamp"})
            continue

        seen_ids.add(eid)
        clean.append(ev)

    return clean, quarantine, rule_counts
