# Real-time location-based campaign pipeline

A serverless-first AWS pipeline that ingests simulated telecom events, flags customers
who connect to towers near a store, and triggers a (simulated) campaign offer in near
real time. A scheduled batch job builds daily summary tables.

> **Status:** Phase 1 of 7 (foundation). See the [roadmap](#roadmap).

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
```

## Deploy to AWS

Requires the AWS CLI (configured) and the AWS SAM CLI.

```bash
make deploy ENV=dev
make upload-reference ENV=dev
make simulate ENV=dev          # Ctrl-C to stop
make teardown ENV=dev          # empties the bucket and deletes the stack
```

## Event contract

```json
{"event_id": "uuid", "customer_id": "C00042", "tower_id": "T017",
 "event_type": "handover", "ts": "2026-12-15T17:16:54.245Z"}
```

Records that fail validation (`src/geo_campaign/schema.py`) are routed to the
quarantine prefix. The simulator injects malformed records (`--bad-rate`) to exercise this.

## Cost notes

Idle cost is low (KMS key, an on-demand table, one Kinesis shard of roughly $11/month at
list price). The Glue streaming job added in Phase 2 is the expensive part, so always
run `make teardown` when you are done. Check current AWS pricing for your region.

## Roadmap

- [x] **Phase 1** Foundation: SAM template, reference data, simulator, tests, CI lint/test
- [ ] **Phase 2** Glue Streaming job (joins, geofence, sinks)
- [ ] **Phase 3** Campaign trigger (DynamoDB Streams, Lambda, SNS)
- [ ] **Phase 4** Daily batch (EventBridge, Step Functions, Athena)
- [ ] **Phase 5** Observability and security hardening
- [ ] **Phase 6** CD with GitHub Actions + OIDC
- [ ] **Phase 7** Architecture diagram, cost table, demo
