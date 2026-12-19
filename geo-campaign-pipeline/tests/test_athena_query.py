import pytest

from geo_campaign.athena_query import format_table, run_query


class FakeAthena:
    def __init__(self, states, pages):
        self.states = list(states)
        self.pages = pages

    def start_query_execution(self, **kwargs):
        self.started = kwargs
        return {"QueryExecutionId": "q1"}

    def get_query_execution(self, QueryExecutionId):  # noqa: N803
        state = self.states.pop(0)
        return {"QueryExecution": {"Status": {"State": state, "StateChangeReason": "boom"}}}

    def get_paginator(self, name):
        pages = self.pages

        class P:
            def paginate(self, **_):
                return pages

        return P()


def rows(*data):
    return {"ResultSet": {"Rows": [{"Data": [{"VarCharValue": c} for c in r]} for r in data]}}


def test_waits_for_success_and_returns_rows():
    client = FakeAthena(["RUNNING", "SUCCEEDED"], [rows(["a", "b"], ["1", "2"])])
    out = run_query(client, "SELECT 1", workgroup="wg", database="db", sleep=lambda _: None)
    assert out == [["a", "b"], ["1", "2"]]
    assert client.started["WorkGroup"] == "wg"


def test_failed_query_raises_with_reason():
    client = FakeAthena(["FAILED"], [])
    with pytest.raises(RuntimeError, match="boom"):
        run_query(client, "x", workgroup="wg", database="db", sleep=lambda _: None)


def test_timeout():
    client = FakeAthena(["RUNNING"] * 10, [])
    with pytest.raises(TimeoutError):
        run_query(client, "x", workgroup="wg", database="db", timeout_s=2, sleep=lambda _: None)


def test_format_table_aligns_columns():
    text = format_table([["store", "n"], ["S001", "5"], ["S10", "12"]])
    assert text.splitlines()[0].startswith("store")
    assert set(text.splitlines()[1]) <= {"-", " "}


def test_format_table_handles_header_only():
    assert "(no rows)" in format_table([["a"]])
