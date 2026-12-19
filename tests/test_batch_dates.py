from datetime import datetime, timezone

import pytest

from geo_campaign.batch_dates import handler, resolve_report_date

NOW = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)


def test_scheduled_run_reports_on_previous_day():
    out = resolve_report_date({"run_time": "2026-12-18T00:30:00Z"}, now=NOW)
    assert out["report_date"] == "2026-12-17"


def test_defaults_to_yesterday_when_no_input():
    assert resolve_report_date({}, now=NOW)["report_date"] == "2026-12-17"


def test_previous_day_crosses_month_boundary():
    out = resolve_report_date(
        {"run_time": "2027-01-01T00:30:00Z"}, now=datetime(2027, 1, 1, tzinfo=timezone.utc)
    )
    assert out["report_date"] == "2026-12-31"


def test_manual_report_date_wins():
    assert (
        resolve_report_date({"report_date": "2026-12-10"}, now=NOW)["report_date"] == "2026-12-10"
    )


def test_today_is_allowed_for_demos():
    assert (
        resolve_report_date({"report_date": "2026-12-18"}, now=NOW)["report_date"] == "2026-12-18"
    )


def test_sql_literals_are_built_from_the_date():
    out = resolve_report_date({"report_date": "2026-12-10"}, now=NOW)
    assert out["date_sql"] == "DATE '2026-12-10'"
    assert out["dt_sql"] == "'2026-12-10'"


@pytest.mark.parametrize(
    "bad",
    ["2026-12-19", "2026-1-5", "12/10/2026", "2026-12-10'; DROP TABLE x;--", "not-a-date"],
)
def test_invalid_or_future_dates_are_rejected(bad):
    with pytest.raises(ValueError):
        resolve_report_date({"report_date": bad}, now=NOW)


def test_handler_tolerates_empty_event():
    assert set(handler(None, None)) == {"report_date", "date_sql", "dt_sql"}
