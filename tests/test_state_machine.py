"""Tests for the daily-batch state machine: structure, SQL syntax, and SQL behaviour."""

import json
import re
from pathlib import Path

import pytest

ASL_PATH = Path(__file__).resolve().parents[1] / "statemachine" / "daily_batch.asl.json"
SUBS = {
    "Database": "main",
    "Bucket": "test-bucket",
    "WorkGroup": "test-wg",
    "BatchDatesFunctionArn": "arn:aws:lambda:us-east-1:123456789012:function:f",
    "AlertTopicArn": "arn:aws:sns:us-east-1:123456789012:alerts",
    "MaxQuarantineRate": "0.1",
}
LITERALS = {"$.date_sql": "DATE '2026-12-17'", "$.dt_sql": "'2026-12-17'"}


def load_asl():
    text = ASL_PATH.read_text()
    for key, value in SUBS.items():
        text = text.replace("${" + key + "}", value)
    assert "${" not in text, "unresolved placeholder"
    return json.loads(text)


@pytest.fixture(scope="module")
def asl():
    return load_asl()


def render(asl, state_name, literals=LITERALS):
    """Fill a States.Format('...{}...', args) QueryString with concrete SQL literals."""
    template = asl["States"][state_name]["Parameters"]["QueryString.$"]
    match = re.fullmatch(r"States\.Format\('(.*)', (.*)\)", template, re.S)
    sql, args = match.group(1), [a.strip() for a in match.group(2).split(", ")]
    assert sql.count("{}") == len(args)
    for arg in args:
        sql = sql.replace("{}", literals[arg], 1)
    return sql


def all_statements(asl):
    stmts = list(asl["States"]["PrepareDdl"]["Result"]["statements"])
    for name, state in asl["States"].items():
        if "QueryString.$" in state.get("Parameters", {}):
            stmts.append(render(asl, name))
    return stmts


# ----------------------------------------------------------------------------- structure
def test_all_transitions_point_at_existing_states(asl):
    names = set(asl["States"])
    assert asl["StartAt"] in names
    for name, state in asl["States"].items():
        targets = [state.get("Next")]
        targets += [c["Next"] for c in state.get("Catch", [])]
        targets += [c["Next"] for c in state.get("Choices", [])]
        targets.append(state.get("Default"))
        for t in filter(None, targets):
            assert t in names, f"{name} -> {t}"


def test_every_state_is_reachable(asl):
    seen, todo = set(), [asl["StartAt"]]
    while todo:
        name = todo.pop()
        if name in seen:
            continue
        seen.add(name)
        s = asl["States"][name]
        todo += [x for x in [s.get("Next"), s.get("Default")] if x]
        todo += [c["Next"] for c in s.get("Catch", []) + s.get("Choices", [])]
    assert seen == set(asl["States"])


def test_every_failure_path_alerts_before_failing(asl):
    for name, state in asl["States"].items():
        if state["Type"] in ("Task", "Map"):
            catch = state.get("Catch")
            if name not in ("NotifyFailure", "NotifyQualityFailure"):
                assert catch and catch[0]["Next"] == "NotifyFailure", name
    assert asl["States"]["NotifyFailure"]["Next"] == "FailRun"
    assert asl["States"]["NotifyQualityFailure"]["Next"] == "FailQuality"


def test_quality_gate_sits_between_audit_and_publish(asl):
    order = ["InsertQuality", "QueryQuality", "GetQualityResult", "ParseQuality", "QualityGate"]
    for a, b in zip(order, order[1:], strict=False):
        assert asl["States"][a]["Next"] == b
    gate = asl["States"]["QualityGate"]
    assert gate["Choices"][0]["Next"] == "DeleteStoreSummary"
    assert gate["Default"] == "NotifyQualityFailure"
    rules = {c["Variable"]: c for c in gate["Choices"][0]["And"]}
    assert rules["$.quality.quarantine_rate"]["NumericLessThanEquals"] == 0.1


def test_publish_steps_delete_before_insert(asl):
    assert asl["States"]["DeleteStoreSummary"]["Next"] == "InsertStoreSummary"
    assert asl["States"]["InsertStoreSummary"]["Next"] == "DeleteSegmentSummary"
    assert asl["States"]["DeleteSegmentSummary"]["Next"] == "InsertSegmentSummary"


def test_all_athena_tasks_use_the_workgroup(asl):
    for state in asl["States"].values():
        if "athena:startQueryExecution" in state.get("Resource", ""):
            assert state["Parameters"]["WorkGroup"] == "test-wg"
    ddl_task = asl["States"]["EnsureTables"]["ItemProcessor"]["States"]["RunDdl"]
    assert ddl_task["Parameters"]["WorkGroup"] == "test-wg"


# ----------------------------------------------------------------------------- SQL syntax
def test_every_statement_parses(asl):
    sqlglot = pytest.importorskip("sqlglot")
    for sql in all_statements(asl):
        dialect = (
            "athena" if sql.lstrip().upper().startswith(("DELETE", "INSERT", "SELECT")) else "hive"
        )
        sqlglot.parse_one(sql, read=dialect)


# ------------------------------------------------------------------------ SQL behaviour
D = "2026-12-17"


@pytest.fixture()
def db(asl):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE enriched_events (event_id VARCHAR, customer_id VARCHAR, tower_id VARCHAR, "
        "event_type VARCHAR, event_ts TIMESTAMP, ingest_ts TIMESTAMP, segment VARCHAR, age_band VARCHAR, "
        "marketing_opt_in BOOLEAN, in_zone BOOLEAN, zone_store_ids VARCHAR[], dt VARCHAR, hr INTEGER)"
    )
    con.execute(
        "CREATE TABLE quarantine_events (event_id VARCHAR, reject_reason VARCHAR, dt VARCHAR)"
    )
    con.execute(
        "CREATE TABLE daily_quality (dt DATE, good_rows BIGINT, good_events BIGINT, quarantined_events BIGINT)"
    )
    con.execute(
        "CREATE TABLE daily_store_summary (dt DATE, store_id VARCHAR, zone_events BIGINT, "
        "unique_customers BIGINT, opted_in_customers BIGINT, towers_seen BIGINT)"
    )
    con.execute(
        "CREATE TABLE daily_segment_summary (dt DATE, segment VARCHAR, events BIGINT, "
        "zone_events BIGINT, unique_customers BIGINT)"
    )
    ts = "TIMESTAMP '2026-12-17 08:00:00'"
    rows = [
        # event_id, customer, tower, segment, opted_in, in_zone, stores, ingest, dt
        ("e1", "C1", "T1", "prepaid", True, True, "['S1']", "08:00:01", D),
        (
            "e1",
            "C1",
            "T1",
            "prepaid",
            True,
            True,
            "['S1']",
            "08:05:00",
            D,
        ),  # duplicate (retried batch)
        ("e2", "C1", "T2", "prepaid", True, True, "['S1']", "08:00:02", D),
        ("e3", "C2", "T2", "postpaid", False, True, "['S1','S2']", "08:00:03", D),
        ("e4", "C3", "T3", "prepaid", True, False, "[]", "08:00:04", D),
        ("e5", "C9", "T1", "prepaid", True, True, "['S1']", "08:00:05", "2026-12-16"),  # other day
    ]
    for eid, cust, tower, seg, opt, zone, stores, ing, dt in rows:
        con.execute(
            f"INSERT INTO enriched_events VALUES ('{eid}','{cust}','{tower}','x',{ts},"
            f"TIMESTAMP '2026-12-17 {ing}','{seg}','25-34',{opt},{zone},{stores}::VARCHAR[],'{dt}',8)"
        )
    con.execute(
        "INSERT INTO quarantine_events VALUES ('b1','x','2026-12-17'),('b2','x','2026-12-17'),('b3','x','2026-12-16')"
    )
    return con


def run(con, asl, *names):
    for name in names:
        con.execute(render(asl, name))


def test_quality_numbers_and_rate(db, asl):
    run(db, asl, "DeleteQuality", "InsertQuality")
    good_rows, good_events, quarantined = db.execute(
        "SELECT good_rows, good_events, quarantined_events FROM daily_quality"
    ).fetchone()
    assert (good_rows, good_events, quarantined) == (
        5,
        4,
        2,
    )  # duplicate counted as a row, not an event
    run(db, asl, "QueryQuality")
    events, rate = db.execute(render(asl, "QueryQuality")).fetchone()
    assert events == 4
    assert rate == pytest.approx(2 / 7)


def test_store_summary_dedupes_and_aggregates(db, asl):
    run(db, asl, "DeleteStoreSummary", "InsertStoreSummary")
    got = db.execute(
        "SELECT store_id, zone_events, unique_customers, opted_in_customers, towers_seen "
        "FROM daily_store_summary ORDER BY store_id"
    ).fetchall()
    # S1: e1 (once), e2, e3 -> 3 events, customers C1 and C2, only C1 opted in, towers T1 and T2
    # S2: e3 -> 1 event, customer C2 who is not opted in
    assert got == [("S1", 3, 2, 1, 2), ("S2", 1, 1, 0, 1)]


def test_segment_summary(db, asl):
    run(db, asl, "DeleteSegmentSummary", "InsertSegmentSummary")
    got = db.execute(
        "SELECT segment, events, zone_events, unique_customers FROM daily_segment_summary ORDER BY segment"
    ).fetchall()
    assert got == [("postpaid", 1, 1, 1), ("prepaid", 3, 2, 2)]


def test_rerunning_a_day_is_idempotent(db, asl):
    for _ in range(3):
        run(
            db,
            asl,
            "DeleteQuality",
            "InsertQuality",
            "DeleteStoreSummary",
            "InsertStoreSummary",
            "DeleteSegmentSummary",
            "InsertSegmentSummary",
        )
    assert db.execute("SELECT count(*) FROM daily_quality").fetchone()[0] == 1
    assert db.execute("SELECT count(*) FROM daily_store_summary").fetchone()[0] == 2
    assert db.execute("SELECT count(*) FROM daily_segment_summary").fetchone()[0] == 2


def test_other_days_are_untouched_by_a_rerun(db, asl):
    db.execute("INSERT INTO daily_store_summary VALUES (DATE '2026-12-16', 'S1', 99, 9, 9, 9)")
    run(db, asl, "DeleteStoreSummary", "InsertStoreSummary")
    assert (
        db.execute(
            "SELECT zone_events FROM daily_store_summary WHERE dt = DATE '2026-12-16'"
        ).fetchone()[0]
        == 99
    )
