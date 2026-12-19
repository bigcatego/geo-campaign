# Real-time location-based campaign pipeline

A serverless-first AWS pipeline that ingests simulated telecom events, flags customers
who connect to towers near a store, and triggers a (simulated) campaign offer in near
real time. A scheduled batch job builds daily summary tables.

> **Status:** Phase 4 of 7 (daily batch). See the [roadmap](#roadmap).

## Architecture

_Diagram: `docs/architecture.png` (added in Phase 7)._

```
Simulator -> Kinesis -> Glue Streaming (PySpark) -> S3 data lake (enriched Parquet)
                              |                  -> S3 quarantine (malformed events)
                              |                  -> DynamoDB (flagged customers, TTL)
                              |                          | DynamoDB Streams
                              |                          v
                              |                   Lambda -> SNS (offer)
S3 reference data ------------+
EventBridge Scheduler -> Step Functions -> Athena -> S3 summaries (daily)
```

## Design decisions

| Decision | Why |
|---|---|
| Tower to store-zone lookup precomputed with haversine | Streaming job does a cheap broadcast join instead of per-event geometry |
| DynamoDB conditional write for dedup | One mechanism handles dedup and campaign trigger ([ADR 0001](docs/adr/0001-dedup-with-conditional-writes.md)) |
| Broadcast joins, reference data reloaded per micro-batch | Small dimensions: no shuffle, and reference updates need no restart |
| Offers keyed by triggering event, hourly notification cap, DLQ | Stream delivery is at-least-once; protects inboxes and cost ([ADR 0003](docs/adr/0003-offer-idempotency-and-notification-cap.md)) |
| Athena partition projection, Iceberg summaries rebuilt per day | No crawler, queryable immediately; re-runs and backfills never duplicate rows |
| Hashed MSISDN, marketing opt-in flag | No raw phone numbers in the pipeline; only opted-in customers are targeted |
| Single KMS key, S3 TLS-only policy, public access blocked | Encryption at rest and in transit by default |
| S3 lifecycle rules | Caps storage cost for a portfolio account |
| Step Functions + EventBridge instead of MWAA | Airflow's managed offering has a high fixed monthly cost; this is the AWS-native equivalent for one daily job |

## Quick start (local, no AWS needed)

```bash
make install
make data            # generates data/reference/*.csv (1000 customers, 50 towers, 5 stores)
make simulate-dry    # prints events instead of sending them
make validate        # ruff + cfn-lint + pytest (same as CI)
make install-spark   # optional: also runs the Spark transform tests (needs Java 11/17/21)
```

## Deploy and run on AWS

Requires the AWS CLI (configured) and the AWS SAM CLI.

```bash
make deploy ENV=dev EMAIL=you@example.com   # stack + Glue script; EMAIL is optional
make upload-reference ENV=dev  # customers, towers, zones -> S3
make glue-start ENV=dev        # starts the streaming job; wait for RUNNING (make glue-status)
make simulate ENV=dev          # second terminal; Ctrl-C to stop
make check ENV=dev             # object counts in enriched/ and quarantine/, flagged customers
make offers ENV=dev            # offers by status: SENT vs SUPPRESSED_CAP
make dlq ENV=dev               # dead-letter queue depth (should be 0)
make lambda-logs ENV=dev       # follow the campaign Lambda
make glue-stop ENV=dev         # stop billing
make teardown ENV=dev          # stops the job, empties the bucket, deletes the stack
```

If you pass `EMAIL`, AWS sends a confirmation message first; click it or no offers arrive.
Real notifications are capped (`MaxNotificationsPerHour`, default 20) so a busy run cannot flood your inbox.
The job starts at `latest`, so start it before the simulator. Parameters (`StartingPosition`,
`DedupTtlHours`, `BatchWindowSize`) are set in `template.yaml`.

## Daily batch

EventBridge Scheduler starts a Step Functions workflow at 00:30 UTC (disabled by default;
set `BatchScheduleState=ENABLED` to turn it on). It builds Iceberg summary tables with Athena
and is safe to re-run for any day ([ADR 0004](docs/adr/0004-daily-batch-design.md)).

```bash
make deploy ENV=dev
make batch-run ENV=dev DATE=2026-12-17     # any day that has data in enriched/
make batch-status ENV=dev                  # SUCCEEDED, or FAILED / quality-gate alert
make batch-results ENV=dev DATE=2026-12-17 # quality row, per-store and per-segment summaries
```

Flow: resolve date, create tables if missing, compute the day's quality row, **stop and
alert if there is no data or too much was quarantined**, otherwise rebuild the store and
segment summaries (delete + insert per day, deduplicated by `event_id`).

## Event contract

```json
{"event_id": "uuid", "customer_id": "C00042", "tower_id": "T017",
 "event_type": "handover", "ts": "2026-12-15T17:16:54.245Z"}
```

Records that fail validation (`src/geo_campaign/schema.py`) are routed to the
quarantine prefix. The simulator injects malformed records (`--bad-rate`) to exercise this.

## Cost notes

Idle cost is low (KMS key, an on-demand table, one Kinesis shard of roughly $11/month at
list price). The Glue streaming job is the expensive part: it needs at least 2 workers
(2 DPU, roughly $0.88/hour at list price, billed per second while running). Always run
`make glue-stop` or `make teardown` when you are done, and check current AWS pricing. The Lambda, SNS and SQS
additions cost cents at this volume.

## Roadmap

- [x] **Phase 1** Foundation: SAM template, reference data, simulator, tests, CI lint/test
- [x] **Phase 2** Glue Streaming job (validation, joins, geofence, S3 + DynamoDB sinks) ([ADR 0002](docs/adr/0002-glue-streaming-design.md))
- [x] **Phase 3** Campaign trigger (DynamoDB Streams, Lambda, SNS, DLQ)
- [x] **Phase 4** Daily batch (EventBridge, Step Functions, Athena, Iceberg summaries)
- [ ] **Phase 5** Observability and security hardening
- [ ] **Phase 6** CD with GitHub Actions + OIDC
- [ ] **Phase 7** Architecture diagram, cost table, demo
