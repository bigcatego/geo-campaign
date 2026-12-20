from datetime import datetime

import pytest
import streaming_job as job
from botocore.exceptions import ClientError

# ----------------------------------------------------------------- DynamoDB sink (no Spark)


class FakeDynamo:
    def __init__(self, reject_pks=(), error_code=None):
        self.calls = []
        self.reject_pks = set(reject_pks)
        self.error_code = error_code

    def put_item(self, **kwargs):
        self.calls.append(kwargs)
        code = self.error_code
        if kwargs["Item"]["pk"]["S"] in self.reject_pks:
            code = "ConditionalCheckFailedException"
        if code:
            raise ClientError({"Error": {"Code": code, "Message": "x"}}, "PutItem")


def flag(customer="C1", store="S1", ts="2026-12-17T07:14:38.236Z"):
    return {
        "customer_id": customer,
        "store_id": store,
        "tower_id": "T1",
        "event_id": "e1",
        "event_ts": ts,
    }


def test_write_flags_builds_item_and_ttl():
    client = FakeDynamo()
    stats = job.write_flags([flag()], "tbl", ttl_hours=24, client=client, now=1_000_000)
    call = client.calls[0]
    assert stats == {"new": 1, "duplicate": 0}
    assert call["TableName"] == "tbl"
    assert call["Item"]["pk"] == {"S": "C1#S1"}
    assert call["Item"]["expires_at"] == {"N": str(1_000_000 + 24 * 3600)}


def test_condition_allows_expired_items():
    client = FakeDynamo()
    job.write_flags([flag()], "tbl", client=client, now=500)
    call = client.calls[0]
    assert "attribute_not_exists" in call["ConditionExpression"]
    assert "#exp < :now" in call["ConditionExpression"]
    assert call["ExpressionAttributeValues"][":now"] == {"N": "500"}


def test_rejected_write_counts_as_duplicate():
    client = FakeDynamo(reject_pks={"C1#S1"})
    stats = job.write_flags([flag(), flag(store="S2")], "tbl", client=client, now=1)
    assert stats == {"new": 1, "duplicate": 1}


def test_other_dynamodb_errors_are_raised():
    client = FakeDynamo(error_code="ProvisionedThroughputExceededException")
    with pytest.raises(ClientError):
        job.write_flags([flag()], "tbl", client=client, now=1)


def test_datetime_timestamps_are_iso_formatted():
    client = FakeDynamo()
    job.write_flags([flag(ts=datetime(2026, 12, 17, 7, 14, 38, 236000))], "t", client=client, now=1)
    assert client.calls[0]["Item"]["flagged_at"] == {"S": "2026-12-17T07:14:38.236"}


# ---------------------------------------------------------------- Spark transform (local)

# ------------------------------------------------------------------------ health metrics


class FakeCloudWatch:
    def __init__(self, fail=False):
        self.calls, self.fail = [], fail

    def put_metric_data(self, **kwargs):
        if self.fail:
            raise RuntimeError("throttled")
        self.calls.append(kwargs)


STATS = {
    "batch_id": 3,
    "events_in": 200,
    "good": 196,
    "quarantined": 4,
    "flags_new": 7,
    "flags_duplicate": 30,
}


def test_publish_metrics_sends_every_batch_figure():
    client = FakeCloudWatch()
    job.publish_metrics(STATS, "dev", client=client)
    call = client.calls[0]
    assert call["Namespace"] == "GeoCampaign/Streaming"
    values = {m["MetricName"]: m["Value"] for m in call["MetricData"]}
    assert values == {
        "EventsIn": 200.0,
        "Good": 196.0,
        "Quarantined": 4.0,
        "FlagsNew": 7.0,
        "FlagsDuplicate": 30.0,
    }
    assert call["MetricData"][0]["Dimensions"] == [{"Name": "Environment", "Value": "dev"}]


def test_metrics_failure_never_breaks_the_batch(capsys):
    job.publish_metrics(STATS, "dev", client=FakeCloudWatch(fail=True))  # must not raise
    assert "metrics_publish_failed" in capsys.readouterr().out


pyspark = pytest.importorskip("pyspark", reason="pip install -r requirements-spark.txt")

EVENT_DDL = (
    "event_id string, customer_id string, tower_id string, event_type string, "
    "ts string, ingest_ts timestamp"
)
INGEST = datetime(2026, 12, 17, 7, 15, 0)
GOOD_TS = "2026-12-17T07:14:38.236Z"


# Glue 5.0 runs Spark 3.5 (ANSI off); Spark 4 turns ANSI on by default. Test both so a runtime
# upgrade cannot silently change how bad data is handled.
@pytest.fixture(scope="module", params=["false", "true"], ids=["ansi-off", "ansi-on"])
def spark(request):
    from pyspark.sql import SparkSession

    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("tests")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", request.param)
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as exc:  # no usable Java
        pytest.skip(f"Spark unavailable: {exc}")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def refs(spark):
    customers = spark.createDataFrame(
        [
            ("C1", "prepaid", "25-34", "true", "T3"),
            ("C2", "postpaid", "35-44", "false", "T3"),
            ("C3", "prepaid", "18-24", "true", "T3"),
        ],
        "customer_id string, segment string, age_band string, "
        "marketing_opt_in string, home_tower string",
    )
    towers = spark.createDataFrame(
        [("T1", "0", "0"), ("T2", "0", "0"), ("T3", "0", "0")],
        "tower_id string, lat string, lon string",
    )
    zones = spark.createDataFrame(
        [("T1", "S1", "A", "1"), ("T2", "S1", "A", "1"), ("T2", "S2", "B", "1")],
        "tower_id string, store_id string, store_name string, distance_m string",
    )
    return customers, towers, zones


def run(spark, refs, rows):
    events = spark.createDataFrame(rows, EVENT_DDL)
    good, bad = job.transform(events, *refs)
    return good, bad


def ev(eid="e1", cust="C1", tower="T1", etype="handover", ts=GOOD_TS):
    return (eid, cust, tower, etype, ts, INGEST)


def test_valid_event_in_zone_is_enriched(spark, refs):
    good, bad = run(spark, refs, [ev(tower="T2")])
    row = good.collect()[0]
    assert bad.count() == 0
    assert row.in_zone is True
    assert sorted(row.zone_store_ids) == ["S1", "S2"]
    assert row.segment == "prepaid" and row.marketing_opt_in is True


def test_valid_event_outside_zone(spark, refs):
    good, _ = run(spark, refs, [ev(tower="T3")])
    row = good.collect()[0]
    assert row.in_zone is False
    assert list(row.zone_store_ids) == []


def test_partition_columns_come_from_event_time(spark, refs):
    good, _ = run(spark, refs, [ev()])
    row = good.collect()[0]
    assert (row.dt, row.hr) == ("2026-12-17", 7)


@pytest.mark.parametrize(
    ("bad_row", "reason"),
    [
        (ev(cust=None), "missing_fields"),
        (ev(tower=""), "missing_fields"),
        ((None, None, None, None, None, INGEST), "missing_fields"),  # truncated JSON -> all null
        (ev(ts="not-a-timestamp"), "bad_timestamp"),
        (ev(tower="T999"), "unknown_tower"),
        (ev(cust="C999"), "unknown_customer"),
    ],
)
def test_bad_events_are_quarantined_with_reason(spark, refs, bad_row, reason):
    good, bad = run(spark, refs, [bad_row])
    assert good.count() == 0
    assert [r.reject_reason for r in bad.collect()] == [reason]


def test_every_event_lands_in_exactly_one_output(spark, refs):
    rows = [ev("a"), ev("b", tower="T3"), ev("c", cust=None), ev("d", ts="x"), ev("e", tower="T9")]
    good, bad = run(spark, refs, rows)
    assert good.count() + bad.count() == len(rows)


def test_duplicate_event_ids_are_dropped_within_a_batch(spark, refs):
    good, _ = run(spark, refs, [ev("dup"), ev("dup")])
    assert good.count() == 1


def test_flags_only_for_opted_in_customers_in_zone(spark, refs):
    rows = [
        ev("a", cust="C1", tower="T2"),
        ev("b", cust="C2", tower="T2"),
        ev("c", cust="C3", tower="T3"),
    ]
    good, _ = run(spark, refs, rows)
    flags = job.extract_flags(good).collect()
    assert {(f.customer_id, f.store_id) for f in flags} == {("C1", "S1"), ("C1", "S2")}


def test_flags_are_deduplicated_per_customer_and_store_keeping_earliest(spark, refs):
    rows = [
        ev("late", tower="T1", ts="2026-12-17T07:14:50.000Z"),
        ev("early", tower="T1", ts="2026-12-17T07:14:10.000Z"),
    ]
    good, _ = run(spark, refs, rows)
    flags = job.extract_flags(good).collect()
    assert len(flags) == 1 and flags[0].event_id == "early"
