"""Resolve which day the daily batch should report on.

Called as the first step of the Step Functions workflow. The scheduler passes
{"run_time": "<scheduled time>"} and the batch reports on the PREVIOUS UTC day; a manual run
can pass {"report_date": "YYYY-MM-DD"} to (re)build any past day.

The result also contains ready-made SQL literals. The state machine cannot do date maths and
its string templating is awkward around quotes, so the literals are built here, from a
strictly validated date, which also makes them injection-safe.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone


def _parse_report_date(value: str) -> date:
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d").date()
    except (TypeError, ValueError) as exc:
        raise ValueError(f"report_date must be YYYY-MM-DD, got {value!r}") from exc
    if parsed.isoformat() != value:
        raise ValueError(f"report_date must be zero-padded YYYY-MM-DD, got {value!r}")
    return parsed


def resolve_report_date(event: dict, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    if event.get("report_date"):
        report = _parse_report_date(event["report_date"])
        if report > now.date():
            raise ValueError(f"report_date {report} is in the future")
    else:
        run_time = event.get("run_time")
        base = datetime.fromisoformat(run_time.replace("Z", "+00:00")) if run_time else now
        report = base.date() - timedelta(days=1)
    iso = report.isoformat()
    return {"report_date": iso, "date_sql": f"DATE '{iso}'", "dt_sql": f"'{iso}'"}


def handler(event, context):
    return resolve_report_date(event or {})
