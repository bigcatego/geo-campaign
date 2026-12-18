# Real-time location-based campaign pipeline



A serverless-first AWS pipeline that ingests simulated telecom tower events, flags opted-in
customers who connect to a tower near one of our stores, and sends a (simulated) offer in near
real time, at most once per customer, store and time window.

It is a portfolio project built to show production habits end to end: infrastructure as code,
idempotent and replay-safe processing, encryption by default, cost controls, tests and CI.
All data is synthetic.

## Status

| Phase | Scope | Status |
|---|---|---|
| 1 | Foundation: SAM template, KMS, S3, Kinesis, DynamoDB, simulator, CI | Built, verified on AWS |
| 2 | Glue streaming job: validation, enrichment, geofence, sinks ([ADR 0002](docs/adr/0002-glue-streaming-design.md)) | Built, verified on AWS |
| 3 | Campaign trigger: DynamoDB Streams, Lambda, offers table, SNS, DLQ ([ADR 0003](docs/adr/0003-offer-idempotency-and-notification-cap.md)) | Built and deployed; end to end not yet proven (see [Prove Phase 3](#prove-phase-3-end-to-end)) |
| 4 | Daily batch: EventBridge Scheduler, Step Functions, Athena | Not started |
| 5 | Observability and security hardening | Not started |
| 6 | Continuous deployment with GitHub Actions and OIDC | Not started |
| 7 | Architecture diagram, cost table, demo | Not started |

## Architecture

```mermaid
flowchart LR
    SIM["Simulator<br/>(make simulate)"] -->|PutRecords| KDS[("Kinesis<br/>events")]
    REF[("S3 reference/<br/>customers, towers, zones")] -.->|broadcast join,<br/>reloaded per batch| GLUE
    KDS --> GLUE["Glue streaming job<br/>PySpark, 10 s micro-batches"]
    GLUE -->|valid events, Parquet<br/>dt / hr| ENR[("S3 enriched/")]
    GLUE -->|rejected + reason| QUA[("S3 quarantine/")]
    GLUE -->|conditional write:<br/>one flag per customer + store| FLAG[("DynamoDB<br/>flagged-customers")]
    FLAG -->|DynamoDB Streams<br/>INSERT / MODIFY| LAM["Lambda<br/>campaign"]
    LAM -->|idempotent put<br/>hourly cap| OFF[("DynamoDB<br/>offers")]
    LAM -->|publish| SNS["SNS topic<br/>email"]
    LAM -.->|after 3 failed retries| DLQ[/"SQS dead-letter queue"/]
    ENR -.-> ATH
    EB["EventBridge Scheduler"] -.-> SFN["Step Functions"] -.-> ATH["Athena"] -.-> SUM[("S3 daily summaries")]

    classDef planned stroke-dasharray: 5 5,fill:#f6f6f6,color:#666
    class EB,SFN,ATH,SUM planned
```

Dashed grey boxes are planned (Phase 4). A rendered diagram will be added at
`docs/architecture.png` in Phase 7.

### How an event flows

1. **Simulate.** The simulator random-walks 1,000 customers between neighbouring towers and
   writes JSON events to Kinesis. About 2% of records are deliberately malformed.
2. **Validate.** Each micro-batch is checked. Bad records go to `quarantine/` with a reason code
   (`missing_fields`, `bad_timestamp`, `unknown_tower`, `unknown_customer`).
3. **Enrich and geofence.** Valid events are joined (broadcast joins, no shuffle) with the
   customer profile and a precomputed tower-to-store-zone map. Every valid event is appended to
   `enriched/` as Parquet partitioned by date and hour, whether or not it is in a zone.
4. **Flag.** Opted-in customers inside a store zone become flags. The job writes each flag to
   DynamoDB with a conditional write, so a customer is flagged once per store per TTL window
   (24 hours by default). A rejected write means "already offered".
5. **Trigger.** The flagged-customers table's stream invokes the campaign Lambda, and only for
   new or changed items, never for TTL deletions.
6. **Offer.** The Lambda records an offer keyed by `customer#store#event_id` (a redelivered stream
   record cannot create a second one), takes a slot from an hourly counter, and publishes to SNS.
   Beyond the cap the offer is stored as `SUPPRESSED_CAP` and nothing is sent.
7. **Fail safely.** Failures are reported per record and retried 3 times, then land in an SQS
   dead-letter queue instead of blocking the stream.

## Quick start (local, no AWS needed)

Requires Python 3.10 or newer.

```bash
make install
make data            # generates data/reference/*.csv (1000 customers, 50 towers, 5 stores)
make simulate-dry    # prints events instead of sending them
make validate        # ruff + cfn-lint + pytest (same as CI)
make install-spark   # optional: also runs the Spark transform tests (needs Java 11/17/21)
```

Without PySpark the Spark transform tests are skipped; CI installs PySpark and Java and runs them.

## Deploy and run on AWS

Requires the AWS CLI (configured with credentials) and the AWS SAM CLI. The default region is
`us-east-1` (`REGION=...` to change it). Every command takes `ENV=dev` (the default).

```bash
make deploy ENV=dev EMAIL=you@example.com   # stack + Glue script; EMAIL is optional
make upload-reference ENV=dev               # customers, towers, zones -> S3
make glue-start ENV=dev                     # start the streaming job; wait for RUNNING (make glue-status)
make simulate ENV=dev                       # in a second terminal; Ctrl-C to stop
make check ENV=dev                          # object counts in enriched/ and quarantine/, flagged customers
make offers ENV=dev                         # offers by status: SENT / SUPPRESSED_CAP / PENDING
make dlq ENV=dev                            # dead-letter queue depth (should be 0)
make lambda-logs ENV=dev                    # follow the campaign Lambda
make glue-stop ENV=dev                      # stop billing
make teardown ENV=dev                       # stop the job, empty the bucket, delete the stack
```

Things that trip people up:

- **Start the job before the simulator.** It reads from `latest` by default, so events sent before
  it is running are never processed (set `StartingPosition=trim_horizon` to replay the 24-hour
  Kinesis retention).
- **Confirm the email subscription.** If you pass `EMAIL`, AWS sends a confirmation message
  first. No offers arrive until you click it.
- **Wait for `RUNNING`.** A streaming job can take a while to start. `make glue-status`
  shows the last 3 runs and any error.
- **`make deploy` does not run `sam build`.** There is nothing to compile, and building would demand
  a local Python that matches the Lambda runtime. The template file is passed explicitly, so a stale
  `.aws-sam/build` copy is never deployed.
- **Parameters other than `Environment` and `NotificationEmail`** are not exposed as `make`
  variables. Change their defaults in `template.yaml`, or call `sam deploy --parameter-overrides`
  yourself (see [Configuration](#configuration)).

## Prove Phase 3 end to end

Phase 3 is deployed but has not yet been observed working from first event to inbox. To prove it:

1. Deploy with `EMAIL=...` and confirm the subscription email from AWS.
2. `make upload-reference`, then `make glue-start` and wait for `RUNNING`.
3. `make simulate` for a few minutes, then stop it.
4. `make check`: `enriched/` has objects and the flagged-customers count is above zero.
5. `make offers`: you should see `SENT` up to the hourly cap (default 20) and the rest as
   `SUPPRESSED_CAP`. The emails you receive should match the `SENT` count.
6. `make dlq`: the queue should be 0. `make lambda-logs` shows a one-line summary per invocation.
7. `make glue-stop`.

Resending the same flag must not create a second offer (the conditional put on `offer_id`
protects against it), and a failed SNS publish must leave no `PENDING` record behind. Both are
covered by unit tests in `tests/test_campaign_handler.py`; step 5 checks them on real AWS.

## Event contract

```json
{"event_id": "uuid", "customer_id": "C00042", "tower_id": "T017",
 "event_type": "handover", "ts": "2026-12-15T17:16:54.245Z"}
```

- `event_type` is one of `attach` (a customer's first event), `handover` (moved to a neighbouring
  tower) or `periodic_update`.
- `ts` is a UTC ISO-8601 timestamp with milliseconds and a trailing `Z`.
- All five fields are required. `src/geo_campaign/schema.py` defines the rules; the Glue job applies
  the same ones in Spark.
- The simulator corrupts records in four ways to exercise quarantine: missing field, truncated
  JSON, bad timestamp, unknown tower (`--bad-rate`, default 0.02).

## Data stores

**S3 data lake** (`geo-campaign-<env>-lake-<account>-<region>`)

| Prefix | Contents | Expires |
|---|---|---|
| `reference/<name>/<name>.csv` | customers, towers, tower_zones | never |
| `glue-scripts/` | the streaming job script | never |
| `enriched/dt=YYYY-MM-DD/hr=H/` | valid events, Parquet | 30 days |
| `quarantine/dt=YYYY-MM-DD/` | rejected events with `reject_reason`, Parquet | 14 days |
| `checkpoints/` | Spark streaming checkpoints | never |
| `athena-results/` | query output (used from Phase 4) | 7 days |

**DynamoDB** (on-demand, encrypted with the project KMS key, TTL enabled)

| Table | Key | Purpose |
|---|---|---|
| `flagged-customers` | `pk = customer_id#store_id` | One item per customer per store per window. Stream (`NEW_IMAGE`) feeds the Lambda. Expires after `DedupTtlHours`. |
| `offers` | `offer_id = customer#store#event_id` | One item per offer with `status` `PENDING`, `SENT` or `SUPPRESSED_CAP`; expires after 30 days. Items with a `RATE#<hour>` key are the hourly send counters (expire after 2 hours). |

**Reference data** is generated, not committed (`data/reference/*.csv` is git-ignored):
1,000 customers (60% prepaid, 30% postpaid, 10% enterprise; 70% marketing opted-in), 50 towers,
5 stores with a 1 km radius, and a tower-to-store-zone map computed with the haversine formula.
Phone numbers exist only as a truncated SHA-256 hash.

## Configuration

Template parameters (defaults in `template.yaml`):

| Parameter | Default | Meaning |
|---|---|---|
| `Environment` | `dev` | `dev` or `prod`. Prod enables DynamoDB point-in-time recovery. |
| `ProjectName` | `geo-campaign` | Prefix for all resource names. |
| `KinesisShardCount` | `1` | Provisioned shards (1 to 4). |
| `StartingPosition` | `latest` | Where the job starts reading: `latest` or `trim_horizon`. |
| `DedupTtlHours` | `24` | One offer per customer per store within this window. |
| `BatchWindowSize` | `10 seconds` | Micro-batch interval. |
| `NotificationEmail` | empty | Optional email subscribed to the offers topic. |
| `MaxNotificationsPerHour` | `20` | Cap on real SNS notifications per hour. |

Simulator options: `--rate` (events/s, default 20), `--duration` (seconds, default 60, `0` = until
Ctrl-C), `--move-prob` (default 0.25), `--bad-rate` (default 0.02), `--seed` (default 42),
`--dry-run`, `--stream-name`, `--region`, `--ref-dir`.

Stack outputs used by the Makefile: `DataLakeBucketName`, `EventStreamName`,
`FlaggedCustomersTableName`, `OffersTableName`, `CampaignDlqUrl`, plus `StreamingJobName`,
`CampaignFunctionName`, `OffersTopicArn`, `GlueJobRoleArn`, `DataKeyArn`, `EventStreamArn` and
`FlaggedCustomersStreamArn`.

## Make targets

| Target | What it does |
|---|---|
| `install` | Install dev dependencies |
| `install-spark` | Optional: install PySpark for the Spark tests |
| `data` | Generate the synthetic reference CSVs locally |
| `lint` | `ruff check`, `ruff format --check`, `cfn-lint template.yaml` |
| `test` | `pytest -q` |
| `validate` | `lint` then `test` (everything CI runs) |
| `simulate-dry` | Print events without touching AWS |
| `deploy` | Deploy the stack, then upload the Glue script |
| `upload-script` | Push `glue/streaming_job.py` to the data lake |
| `upload-reference` | Push the reference CSVs to the data lake |
| `simulate` | Stream events into Kinesis until Ctrl-C |
| `glue-start` / `glue-stop` / `glue-status` | Start, stop and inspect the streaming job |
| `check` | What has landed in S3 and DynamoDB |
| `offers` | Offer counts by status |
| `lambda-logs` | Follow the campaign Lambda logs |
| `dlq` | Dead-letter queue depth |
| `teardown` | Stop the job, empty the bucket, delete the stack |

## Design decisions

| Decision | Why |
|---|---|
| Tower to store-zone lookup precomputed with haversine | The streaming job does a cheap broadcast join instead of per-event geometry |
| DynamoDB conditional write for dedup | One mechanism handles dedup and campaign trigger ([ADR 0001](docs/adr/0001-dedup-with-conditional-writes.md)) |
| Glue 5.0 `foreachBatch`, broadcast joins, reference data reloaded per micro-batch | Small dimensions mean no shuffle, and reference updates need no restart ([ADR 0002](docs/adr/0002-glue-streaming-design.md)) |
| All event fields read as strings | Bad values reach our own validation and get a reason code instead of being silently nulled |
| Offers keyed by triggering event, hourly notification cap, DLQ | Stream delivery is at-least-once; protects inboxes and cost ([ADR 0003](docs/adr/0003-offer-idempotency-and-notification-cap.md)) |
| Hashed MSISDN, marketing opt-in flag | No raw phone numbers in the pipeline; only opted-in customers are targeted |
| Single KMS key, TLS-only bucket policy, public access blocked | Encryption at rest and in transit by default |
| S3 lifecycle rules | Caps storage cost for a portfolio account |
| Step Functions + EventBridge instead of MWAA (Phase 4) | Managed Airflow has a high fixed monthly cost; this is the AWS-native equivalent for one daily job |

## Security

- One customer-managed KMS key (rotation on) encrypts S3, Kinesis and both DynamoDB tables.
  SNS uses the AWS-managed key and the DLQ uses SQS-managed encryption.
- The bucket blocks all public access, enforces owner-owned objects and denies non-TLS requests.
- IAM is scoped per resource: the Glue role can read only `reference/` and `glue-scripts/`, write
  only `enriched/`, `quarantine/` and `checkpoints/`, and `PutItem` only on the flagged-customers
  table. The Lambda can write only the offers table, publish only to its topic and send only to its DLQ.
- No raw phone numbers anywhere, and offers go only to opted-in customers.

Broader hardening (alarms, audit logging, least-privilege review) is Phase 5.

## Cost

Idle cost is low: the KMS key, on-demand DynamoDB tables and one Kinesis shard (roughly
$11/month at list price). The **Glue streaming job is the expensive part**: it needs at least 2
workers (2 DPU, roughly $0.88/hour at list price, billed per second while running). Always run
`make glue-stop` or `make teardown` when you are done. Lambda, SNS and SQS cost cents at this
volume. Prices are approximate; check current AWS pricing for your region. A full cost table is
part of Phase 7.

## Known limitations

From the ADRs, kept visible on purpose:

- **Truncated JSON loses its raw payload.** It arrives as an all-null row and is quarantined as
  `missing_fields`. Keeping raw bytes needs a separate raw archive (for example Firehose to S3).
- **Output is at-least-once.** A retried micro-batch can append duplicate Parquet files. Events
  are deduplicated by `event_id` within a batch, and the Phase 4 batch job will dedupe across batches.
- **The notification cap can undercount by one** if the Lambda crashes between the counter
  increment and the publish. Acceptable for marketing messages, not for payments.
- **DynamoDB writes from the Glue job run on the driver.** Fine at this scale; they would move to
  `foreachPartition` at much larger volume.

## Roadmap (pending)

- **Phase 4: daily batch.** EventBridge Scheduler starts a Step Functions workflow that runs Athena
  queries over `enriched/` and writes daily summary tables to S3, deduplicating events across
  micro-batches. The `athena-results/` prefix and its lifecycle rule are already in the template.
- **Phase 5: observability and security hardening.** CloudWatch alarms and a dashboard (the Glue
  job already emits consumer-lag metrics and the Lambda writes structured summaries), DLQ and
  failure alerts, and a least-privilege review. A raw-event archive is a candidate.
- **Phase 6: continuous deployment.** GitHub Actions deploys the stack using OIDC, with no
  long-lived AWS keys.
- **Phase 7: documentation.** Rendered architecture diagram, a cost table and a short demo.

## Repository layout

```
.
├── template.yaml                 # SAM / CloudFormation: all infrastructure
├── Makefile                      # developer and operations commands
├── glue/streaming_job.py         # Glue streaming job (pure functions + Glue wiring)
├── src/geo_campaign/
│   ├── campaign_handler.py       # Lambda: stream record -> offer -> SNS
│   ├── simulator.py              # event generator (Kinesis or --dry-run)
│   ├── reference_data.py         # synthetic customers, towers, stores, zones
│   ├── schema.py                 # event contract and validation
│   └── geo.py                    # haversine distance
├── tests/                        # pytest suite (handler, simulator, reference data, Spark job)
├── data/reference/               # generated CSVs (git-ignored)
├── docs/adr/                     # architecture decision records 0001 to 0003
└── .github/workflows/ci.yml      # lint, cfn-lint and tests on Python 3.10 and 3.12
```

## Testing and CI

`make validate` runs the same checks as CI: `ruff check`, `ruff format --check`, `cfn-lint
template.yaml` and `pytest`. CI runs on every pull request and push to `main`, on Python 3.10 and
3.12 with Java 17 and PySpark so the Spark transform tests run too. The Glue job's logic lives in
pure functions (`transform`, `extract_flags`, `write_flags`) so it can be unit-tested without the
Glue runtime; the Lambda handler is tested with stubbed DynamoDB and SNS clients.

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `make check` shows zero objects everywhere | The job is not running, or it started after the simulator. Check `make glue-status`, start the job, then run the simulator. |
| Glue run `FAILED` with `AccessDenied` on `..._$folder$` | The S3 filesystem writes empty directory marker objects at the bucket root. The template grants these (`enriched_$folder$`, `quarantine_$folder$`, `checkpoints_$folder$`); redeploy with `make deploy`. |
| Glue run shows `STOPPED` with no error | The run was stopped (by `make glue-stop`, `make teardown` or the console). Start a new one with `make glue-start`. |
| Offers recorded but no email | The SNS subscription is unconfirmed, or the hourly cap was reached (`make offers` shows `SUPPRESSED_CAP`). |
| `make dlq` is above 0 | A stream batch failed all retries. Read `make lambda-logs` for the exception; the queue message identifies the failed batch (stream shard and sequence numbers), not the record itself. |
