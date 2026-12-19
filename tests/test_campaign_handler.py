import pytest
from botocore.exceptions import ClientError

from geo_campaign import campaign_handler as h

HOUR = 3600
T0 = 1_800_000_000  # a fixed "now"


class FakeDdb:
    """Just enough of DynamoDB's conditional semantics for the handler."""

    def __init__(self):
        self.items = {}

    @staticmethod
    def _conditional_error():
        return ClientError(
            {"Error": {"Code": "ConditionalCheckFailedException", "Message": "x"}}, "op"
        )

    def put_item(self, TableName, Item, ConditionExpression=None):  # noqa: N803
        key = Item["offer_id"]["S"]
        if ConditionExpression and key in self.items:
            raise self._conditional_error()
        self.items[key] = dict(Item)

    def update_item(self, TableName, Key, UpdateExpression, ExpressionAttributeValues, **kw):  # noqa: N803
        key = Key["offer_id"]["S"]
        values = ExpressionAttributeValues
        if UpdateExpression.startswith("ADD"):
            current = int(self.items.get(key, {}).get("sent_count", {"N": "0"})["N"])
            if current >= int(values[":cap"]["N"]):
                raise self._conditional_error()
            self.items.setdefault(key, {"offer_id": {"S": key}})["sent_count"] = {
                "N": str(current + 1)
            }
        else:
            self.items[key]["status"] = {"S": values[":s"]["S"]}

    def delete_item(self, TableName, Key):  # noqa: N803
        self.items.pop(Key["offer_id"]["S"], None)

    def statuses(self):
        return {k: v["status"]["S"] for k, v in self.items.items() if "status" in v}


class FakeSns:
    def __init__(self, fail_times=0):
        self.published = []
        self.fail_times = fail_times

    def publish(self, **kwargs):
        if self.fail_times:
            self.fail_times -= 1
            raise RuntimeError("sns down")
        self.published.append(kwargs)


def record(event_name="INSERT", customer="C1", store="S001", event_id="e1", seq="1"):
    image = {
        "pk": {"S": f"{customer}#{store}"},
        "customer_id": {"S": customer},
        "store_id": {"S": store},
        "event_id": {"S": event_id},
        "tower_id": {"S": "T1"},
        "flagged_at": {"S": "2026-12-17T07:14:38.236Z"},
        "expires_at": {"N": "100"},
    }
    return {"eventName": event_name, "dynamodb": {"SequenceNumber": seq, "NewImage": image}}


def run(records, ddb, sns, cap=20, now_s=T0):
    return h.process_event(
        {"Records": records},
        ddb=ddb,
        sns=sns,
        table="offers",
        topic_arn="arn:topic",
        max_per_hour=cap,
        now_s=now_s,
    )


def test_new_flag_records_and_publishes_offer():
    ddb, sns = FakeDdb(), FakeSns()
    result = run([record()], ddb, sns)
    assert result == {"batchItemFailures": []}
    assert len(sns.published) == 1
    assert "CBD Flagship" in sns.published[0]["Message"]
    assert ddb.statuses() == {"C1#S001#e1": "SENT"}


def test_redelivered_stream_record_does_not_send_twice():
    ddb, sns = FakeDdb(), FakeSns()
    run([record()], ddb, sns)
    run([record()], ddb, sns)
    assert len(sns.published) == 1


def test_hourly_cap_suppresses_extra_offers_but_still_records_them():
    ddb, sns = FakeDdb(), FakeSns()
    flags = [record(customer=f"C{i}", event_id=f"e{i}", seq=str(i)) for i in range(5)]
    run(flags, ddb, sns, cap=2)
    assert len(sns.published) == 2
    statuses = list(ddb.statuses().values())
    assert statuses.count("SENT") == 2 and statuses.count("SUPPRESSED_CAP") == 3


def test_cap_resets_in_the_next_hour():
    ddb, sns = FakeDdb(), FakeSns()
    run([record(customer="C1", event_id="a")], ddb, sns, cap=1, now_s=T0)
    run([record(customer="C2", event_id="b")], ddb, sns, cap=1, now_s=T0)
    run([record(customer="C3", event_id="c")], ddb, sns, cap=1, now_s=T0 + HOUR)
    assert len(sns.published) == 2


def test_ttl_removals_are_ignored():
    ddb, sns = FakeDdb(), FakeSns()
    run([record(event_name="REMOVE")], ddb, sns)
    assert sns.published == [] and ddb.items == {}


def test_publish_failure_is_reported_and_retry_succeeds():
    ddb, sns = FakeDdb(), FakeSns(fail_times=1)
    first = run([record(seq="42")], ddb, sns)
    assert first == {"batchItemFailures": [{"itemIdentifier": "42"}]}
    assert ddb.statuses() == {}  # pending record was removed
    second = run([record(seq="42")], ddb, sns)
    assert second == {"batchItemFailures": []}
    assert len(sns.published) == 1


def test_one_failing_record_does_not_block_the_rest():
    ddb, sns = FakeDdb(), FakeSns(fail_times=1)
    batch = [
        record(customer="C1", event_id="a", seq="1"),
        record(customer="C2", event_id="b", seq="2"),
    ]
    result = run(batch, ddb, sns)
    assert result == {"batchItemFailures": [{"itemIdentifier": "1"}]}
    assert ddb.statuses() == {"C2#S001#b": "SENT"}


def test_unknown_store_falls_back_to_store_id():
    assert "S999" in h.build_message({"store_id": "S999"})


@pytest.mark.parametrize("event_name", ["INSERT", "MODIFY"])
def test_modify_events_are_handled_too(event_name):
    # An expired-but-not-yet-deleted item that gets re-flagged arrives as MODIFY.
    ddb, sns = FakeDdb(), FakeSns()
    run([record(event_name=event_name)], ddb, sns)
    assert len(sns.published) == 1
