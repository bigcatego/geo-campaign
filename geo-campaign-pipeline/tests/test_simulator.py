import json

import pytest

from geo_campaign.reference_data import generate
from geo_campaign.schema import parse_event
from geo_campaign.simulator import (
    EventSimulator,
    Tower,
    build_neighbours,
    chunked,
    put_with_retry,
)


@pytest.fixture(scope="module")
def ref():
    data = generate(n_customers=100, n_towers=20, seed=1)
    towers = [Tower(t["tower_id"], t["lat"], t["lon"]) for t in data["towers"]]
    return data["customers"], towers


def test_valid_events_pass_schema(ref):
    customers, towers = ref
    known = {t.tower_id for t in towers}
    sim = EventSimulator(customers, towers, bad_rate=0.0)
    for key, payload in sim.next_batch(300):
        event = parse_event(payload, known_towers=known)
        assert event["customer_id"] == key


def test_all_corrupted_events_are_rejected(ref):
    customers, towers = ref
    known = {t.tower_id for t in towers}
    sim = EventSimulator(customers, towers, bad_rate=1.0)
    for _, payload in sim.next_batch(300):
        with pytest.raises(ValueError):
            parse_event(payload, known_towers=known)


def test_bad_rate_is_roughly_respected(ref):
    customers, towers = ref
    known = {t.tower_id for t in towers}
    sim = EventSimulator(customers, towers, bad_rate=0.2)
    bad = 0
    for _, payload in sim.next_batch(2000):
        try:
            parse_event(payload, known_towers=known)
        except ValueError:
            bad += 1
    assert 0.15 < bad / 2000 < 0.25


def test_deterministic_with_seed_and_fixed_clock(ref):
    from datetime import datetime, timezone

    customers, towers = ref
    clock = lambda: datetime(2026, 1, 1, tzinfo=timezone.utc)  # noqa: E731
    a = EventSimulator(customers, towers, seed=9, clock=clock).next_batch(50)
    b = EventSimulator(customers, towers, seed=9, clock=clock).next_batch(50)
    assert a == b
    assert json.loads(a[-1][1])["ts"] == "2026-01-01T00:00:00.000Z"


def test_customers_only_move_to_neighbour_towers(ref):
    customers, towers = ref
    neighbours = build_neighbours(towers, 4)
    sim = EventSimulator(customers, towers, move_prob=1.0)
    last = {c["customer_id"]: c["home_tower"] for c in customers}
    for _, payload in sim.next_batch(500):
        e = json.loads(payload)
        if e["event_type"] == "handover":
            assert e["tower_id"] in neighbours[last[e["customer_id"]]]
        last[e["customer_id"]] = e["tower_id"]


def test_chunked_respects_size():
    chunks = list(chunked([("k", b"x")] * 1201, 500))
    assert [len(c) for c in chunks] == [500, 500, 201]


class FlakyKinesis:
    """Fails the first record of the first call, then succeeds."""

    def __init__(self):
        self.calls = []

    def put_records(self, StreamName, Records):  # noqa: N803
        self.calls.append(list(Records))
        if len(self.calls) == 1:
            results = [{"ErrorCode": "ProvisionedThroughputExceededException"}] + [
                {"SequenceNumber": "1"} for _ in Records[1:]
            ]
            return {"FailedRecordCount": 1, "Records": results}
        return {"FailedRecordCount": 0, "Records": [{"SequenceNumber": "1"} for _ in Records]}


def test_put_with_retry_resends_only_failed_records():
    client = FlakyKinesis()
    records = [(f"c{i}", b"{}") for i in range(3)]
    put_with_retry(client, "s", records, sleep=lambda _: None)
    assert len(client.calls) == 2
    assert [e["PartitionKey"] for e in client.calls[1]] == ["c0"]


def test_put_with_retry_gives_up():
    class AlwaysFails:
        def put_records(self, StreamName, Records):  # noqa: N803
            return {
                "FailedRecordCount": len(Records),
                "Records": [{"ErrorCode": "x"}] * len(Records),
            }

    with pytest.raises(RuntimeError):
        put_with_retry(AlwaysFails(), "s", [("c", b"{}")], max_retries=2, sleep=lambda _: None)


def test_warm_start_emits_no_attach_events(ref):
    customers, towers = ref
    events = [json.loads(p) for _, p in EventSimulator(customers, towers).next_batch(200)]
    assert all(e["event_type"] != "attach" for e in events)
    assert any(e["event_type"] == "handover" for e in events)


def test_cold_start_emits_attach_first(ref):
    customers, towers = ref
    events = [
        json.loads(p) for _, p in EventSimulator(customers, towers, warm_start=False).next_batch(20)
    ]
    assert events[0]["event_type"] == "attach"


def test_run_exits_with_helpful_message_when_reference_data_missing(tmp_path):
    import argparse

    from geo_campaign.simulator import run

    with pytest.raises(SystemExit) as exc:
        run(argparse.Namespace(ref_dir=tmp_path))
    assert "make data" in str(exc.value)


def test_timestamps_are_spread_across_the_batch_second(ref):
    from datetime import datetime, timezone

    customers, towers = ref
    clock = lambda: datetime(2026, 1, 1, tzinfo=timezone.utc)  # noqa: E731
    batch = EventSimulator(customers, towers, clock=clock).next_batch(20)
    stamps = [json.loads(p)["ts"] for _, p in batch]
    assert stamps == sorted(stamps)
    assert len(set(stamps)) == 20
    assert stamps[0] == "2025-12-31T23:59:59.050Z"
