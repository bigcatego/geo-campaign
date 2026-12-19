"""Event contract. The Glue streaming job applies the same rules to decide
what is routed to the quarantine prefix."""

from __future__ import annotations

import json
from datetime import datetime

REQUIRED_FIELDS = ("event_id", "customer_id", "tower_id", "event_type", "ts")
TS_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def parse_event(raw: bytes | str, known_towers: set[str] | None = None) -> dict:
    """Parse and validate one raw event. Raises ValueError with a reason code."""
    try:
        data = json.loads(raw)
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError("invalid_json") from exc
    if not isinstance(data, dict):
        raise ValueError("not_an_object")
    missing = [f for f in REQUIRED_FIELDS if not data.get(f)]
    if missing:
        raise ValueError(f"missing_fields:{','.join(missing)}")
    try:
        datetime.strptime(data["ts"], TS_FORMAT)
    except (TypeError, ValueError) as exc:
        raise ValueError("bad_timestamp") from exc
    if known_towers is not None and data["tower_id"] not in known_towers:
        raise ValueError("unknown_tower")
    return data
