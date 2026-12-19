"""Telecom event simulator.

Customers random-walk between neighbouring towers and emit events that are
streamed to Kinesis. A configurable fraction of records is deliberately
malformed so the pipeline's quarantine path gets exercised.

Usage:
    python -m geo_campaign.simulator --dry-run --duration 3
    python -m geo_campaign.simulator --stream-name geo-campaign-dev-events --rate 50
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import sys
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from geo_campaign.geo import haversine_m

MAX_RECORDS_PER_REQUEST = 500  # Kinesis PutRecords hard limit
CORRUPTIONS = ("missing_field", "truncated_json", "bad_timestamp", "unknown_tower")

Record = tuple[str, bytes]  # (partition key, payload)


@dataclass(frozen=True)
class Tower:
    tower_id: str
    lat: float
    lon: float


def load_towers(path: Path) -> list[Tower]:
    with path.open() as fh:
        return [Tower(r["tower_id"], float(r["lat"]), float(r["lon"])) for r in csv.DictReader(fh)]


def load_customers(path: Path) -> list[dict]:
    with path.open() as fh:
        return list(csv.DictReader(fh))


def build_neighbours(towers: list[Tower], k: int = 4) -> dict[str, list[str]]:
    """For each tower, the k geographically nearest towers (handover candidates)."""
    result = {}
    for t in towers:
        ranked = sorted(
            (o for o in towers if o.tower_id != t.tower_id),
            key=lambda o: haversine_m(t.lat, t.lon, o.lat, o.lon),
        )
        result[t.tower_id] = [o.tower_id for o in ranked[:k]]
    return result


class EventSimulator:
    def __init__(
        self,
        customers: list[dict],
        towers: list[Tower],
        *,
        seed: int = 42,
        move_prob: float = 0.25,
        bad_rate: float = 0.0,
        neighbours_k: int = 4,
        warm_start: bool = True,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._rng = random.Random(seed)
        self._ids = [c["customer_id"] for c in customers]
        self._state = {c["customer_id"]: c["home_tower"] for c in customers}
        self._neighbours = build_neighbours(towers, neighbours_k)
        # warm_start: customers are already attached, so movement starts immediately.
        self._seen: set[str] = set(self._ids) if warm_start else set()
        self._move_prob = move_prob
        self._bad_rate = bad_rate
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def _event(self, ts: datetime) -> dict:
        cid = self._rng.choice(self._ids)
        tower = self._state[cid]
        if cid not in self._seen:
            etype = "attach"
            self._seen.add(cid)
        elif self._rng.random() < self._move_prob:
            tower = self._rng.choice(self._neighbours[tower])
            self._state[cid] = tower
            etype = "handover"
        else:
            etype = "periodic_update"
        return {
            "event_id": str(uuid.UUID(int=self._rng.getrandbits(128), version=4)),
            "customer_id": cid,
            "tower_id": tower,
            "event_type": etype,
            "ts": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        }

    def _corrupt(self, event: dict) -> bytes:
        kind = self._rng.choice(CORRUPTIONS)
        if kind == "truncated_json":
            text = json.dumps(event, separators=(",", ":"))
            return text[: len(text) // 2].encode()
        broken = dict(event)
        if kind == "missing_field":
            del broken[self._rng.choice(["customer_id", "tower_id"])]
        elif kind == "bad_timestamp":
            broken["ts"] = "not-a-timestamp"
        else:
            broken["tower_id"] = "T999"
        return json.dumps(broken, separators=(",", ":")).encode()

    def next_batch(self, n: int) -> list[Record]:
        records = []
        now = self._clock()
        for i in range(n):
            # Spread events over the last second rather than stamping them all identically.
            event = self._event(now - timedelta(seconds=(n - 1 - i) / n))
            if self._rng.random() < self._bad_rate:
                payload = self._corrupt(event)
            else:
                payload = json.dumps(event, separators=(",", ":")).encode()
            # Partition by customer so one customer's events stay ordered in a shard.
            records.append((event["customer_id"], payload))
        return records


def chunked(items: list[Record], size: int) -> Iterator[list[Record]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]


def put_with_retry(
    client,
    stream_name: str,
    records: Iterable[Record],
    *,
    max_retries: int = 5,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """PutRecords can partially fail; retry only the failed entries with backoff."""
    entries = [{"Data": data, "PartitionKey": key} for key, data in records]
    total = len(entries)
    attempt = 0
    while entries:
        resp = client.put_records(StreamName=stream_name, Records=entries)
        if not resp.get("FailedRecordCount"):
            return total
        entries = [e for e, r in zip(entries, resp["Records"], strict=True) if "ErrorCode" in r]
        attempt += 1
        if attempt > max_retries:
            raise RuntimeError(f"{len(entries)} records still failing after {max_retries} retries")
        sleep(min(5.0, 0.1 * 2**attempt) * (0.5 + random.random() / 2))
    return total


def run(args: argparse.Namespace) -> int:
    missing = [n for n in ("customers.csv", "towers.csv") if not (args.ref_dir / n).exists()]
    if missing:
        sys.exit(
            f"Reference data not found in {args.ref_dir} (missing: {', '.join(missing)}).\n"
            "Generate it first with: make data"
        )
    customers = load_customers(args.ref_dir / "customers.csv")
    towers = load_towers(args.ref_dir / "towers.csv")
    sim = EventSimulator(
        customers, towers, seed=args.seed, move_prob=args.move_prob, bad_rate=args.bad_rate
    )

    client = None
    if not args.dry_run:
        if not args.stream_name:
            sys.exit("--stream-name (or STREAM_NAME env var) is required unless --dry-run")
        import boto3

        client = boto3.client("kinesis", region_name=args.region)

    deadline = time.monotonic() + args.duration if args.duration > 0 else None
    total = 0
    try:
        while deadline is None or time.monotonic() < deadline:
            tick = time.monotonic()
            batch = sim.next_batch(args.rate)
            if client is None:
                for _, payload in batch:
                    print(payload.decode())
            else:
                for chunk in chunked(batch, MAX_RECORDS_PER_REQUEST):
                    put_with_retry(client, args.stream_name, chunk)
            total += len(batch)
            print(f"sent {len(batch)} events (total {total})", file=sys.stderr)
            time.sleep(max(0.0, 1.0 - (time.monotonic() - tick)))
    except KeyboardInterrupt:
        print("\nstopped by user", file=sys.stderr)
    return total


def main() -> None:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--ref-dir", type=Path, default=Path("data/reference"))
    p.add_argument("--stream-name", default=os.environ.get("STREAM_NAME"))
    p.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
    p.add_argument("--rate", type=int, default=20, help="events per second")
    p.add_argument("--duration", type=int, default=60, help="seconds; 0 = run until Ctrl-C")
    p.add_argument("--move-prob", type=float, default=0.25, help="chance an event is a handover")
    p.add_argument("--bad-rate", type=float, default=0.02, help="fraction of malformed records")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--dry-run", action="store_true", help="print events instead of calling AWS")
    run(p.parse_args())


if __name__ == "__main__":
    main()
