# Real-time location-based campaign pipeline



A serverless-first AWS pipeline that ingests simulated telecom tower events, flags opted-in
customers who connect to a tower near one of our stores, and sends a (simulated) offer in near
real time, at most once per customer, store and time window. A scheduled batch job turns each
day's events into summary tables.

It is a portfolio project built to show production habits end to end: infrastructure as code,
idempotent and replay-safe processing, encryption by default, cost controls, tests and CI.
All data is synthetic.

## Status

| Phase | Scope | Status |
|---|---|---|
| 1 | Foundation: SAM template, KMS, S3, Kinesis, DynamoDB, simulator, CI | Built, verified on AWS |
| 2 | Glue streaming job: validation, enrichment, geofence, sinks ([ADR 0002](docs/adr/0002-glue-streaming-design.md)) | Built, verified on AWS |
| 3 | Campaign trigger: DynamoDB Streams, Lambda, offers table, SNS, DLQ ([ADR 0003](docs/adr/0003-offer-idempotency-and-notification-cap.md)) | Built, verified on AWS (a flagged customer becomes exactly one offer, a replay creates no second one, DLQ stays empty). A live Glue-to-inbox demo is still to do |
| 4 | Daily batch: EventBridge Scheduler, Step Functions, Athena, Iceberg summaries ([ADR 0004](docs/adr/0004-daily-batch-design.md)) | Built, verified on AWS, including an idempotent re-run ([results](#daily-batch-results-2026-12-17)) |
| 5 | Observability and cost control: dashboard, alarms, budget, Glue watchdog ([ADR 0005](docs/adr/0005-observability-and-cost-guards.md)) | Built and deployed; dashboard and custom metrics verified on AWS (see below). Alarm and watchdog behaviour not yet exercised |
| 6 | Continuous deployment with GitHub Actions and OIDC ([ADR 0006](docs/adr/0006-cicd-with-oidc-and-service-role.md), [setup](docs/ci-cd-setup.md)) | Built and verified: a merge to `main` deployed `dev` through OIDC and the CloudFormation service role, and the smoke tests passed |
| 7 | Architecture diagram, cost table, demo runbook ([demo](docs/demo.md)) | Done. A recorded live run of the demo is still to capture |

## Architecture

![Architecture of the whole system: CI/CD, real-time path, daily batch, operations and security](docs/images/architecture.svg)

The data flow in more detail:

```mermaid
flowchart LR
    SIM["Simulator<br/>(make simulate)"] -->|"PutRecords"| KDS[("Kinesis<br/>events")]
    REF[("S3 reference/<br/>customers, towers, zones")] -.->|"broadcast join,<br/>reloaded per batch"| GLUE
    KDS --> GLUE["Glue streaming job<br/>PySpark, 10 s micro-batches"]
    GLUE -->|"valid events, Parquet<br/>dt / hr"| ENR[("S3 enriched/")]
    GLUE -->|"rejected + reason"| QUA[("S3 quarantine/")]
    GLUE -->|"conditional write:<br/>one flag per customer + store"| FLAG[("DynamoDB<br/>flagged-customers")]
    FLAG -->|"DynamoDB Streams<br/>INSERT / MODIFY"| LAM["Lambda<br/>campaign"]
    LAM -->|"idempotent put,<br/>hourly cap"| OFF[("DynamoDB<br/>offers")]
    LAM -->|"publish"| SNS["SNS offers topic<br/>email"]
    LAM -.->|"after 3 failed retries"| DLQ[/"SQS dead-letter queue"/]

    EB["EventBridge Scheduler<br/>00:30 UTC"] --> SFN["Step Functions<br/>daily batch"]
    ENR --> ATH["Athena +<br/>Glue Data Catalog"]
    QUA --> ATH
    SFN -->|"1. audit quality<br/>2. publish if gate passes"| ATH
    ATH -->|"delete + insert per day"| SUM[("S3 Iceberg summaries<br/>store, segment, quality")]
    SFN -.->|"failure or gate blocked"| ALERT[/"SNS alert topic<br/>(KMS key)"/]

    WD["Glue watchdog<br/>every 15 min"] -.->|"stops runs older than 4 h"| GLUE
    WD -.-> ALERT
    CW["CloudWatch alarms,<br/>dashboard, budget"] -.-> ALERT

    classDef ops stroke-dasharray: 5 5,fill:#f6f6f6,color:#666
    class WD,CW,ALERT ops
```

Dashed grey boxes are the Phase 5 operational guards (deployed; the dashboard and metrics are verified, the alarms and watchdog are not yet exercised).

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
8. **Summarise (daily).** EventBridge Scheduler starts a Step Functions workflow at 00:30 UTC
   (disabled by default). Athena first computes a quality row for the day. If there is no data, or
   the quarantine rate is above the threshold, the workflow alerts and stops. Otherwise it
   rebuilds the per-store and per-segment summary tables (Iceberg, delete then insert per day,
   deduplicated by `event_id`), so any day can be re-run safely.
9. **Watch the cost.** A watchdog Lambda stops streaming runs older than 4 hours. Alarms, a
   dashboard and a budget alert report to one SNS alert topic.

## Quick start (local, no AWS needed)

Requires Python 3.10 or newer.

```bash
make install
make data            # generates data/reference/*.csv (1000 customers, 50 towers, 5 stores)
make simulate-dry    # prints events instead of sending them
make validate        # ruff + cfn-lint + pytest (same as CI)
make install-spark   # optional: also runs the Spark transform tests (needs Java 11/17/21)
```

`make install` also installs DuckDB and sqlglot, which the daily-batch SQL tests use. Without
PySpark the Spark transform tests are skipped; CI installs PySpark and Java and runs them.

## Deploy and run on AWS

Requires the AWS CLI (configured with credentials) and the AWS SAM CLI. The default region is
`us-east-1` (`REGION=...` to change it). Every command takes `ENV=dev` (the default).

```bash
make deploy ENV=dev EMAIL=you@example.com PARAMS="MonthlyBudgetUsd=10"   # EMAIL and PARAMS optional
make upload-reference ENV=dev               # customers, towers, zones -> S3
make glue-start ENV=dev                     # start the streaming job; wait for RUNNING (make glue-status)
make simulate ENV=dev                       # in a second terminal; Ctrl-C to stop
make check ENV=dev                          # object counts in enriched/ and quarantine/, flagged customers
make offers ENV=dev                         # offers by status: SENT / SUPPRESSED_CAP / PENDING
make dlq ENV=dev                            # dead-letter queue depth (should be 0)
make lambda-logs ENV=dev                    # follow the campaign Lambda
make glue-stop ENV=dev                      # stop billing
```

Daily batch (works on any day that has data in `enriched/`, with or without the Glue job running):

```bash
make batch-run ENV=dev DATE=2026-12-17      # start the Step Functions workflow (about 10 minutes)
make batch-status ENV=dev                   # RUNNING, SUCCEEDED or FAILED
make batch-results ENV=dev DATE=2026-12-17  # quality row, per-store and per-segment summaries
```

Operations:

```bash
make dashboard-url ENV=dev                  # CloudWatch dashboard
make alarms ENV=dev                         # OK / ALARM / INSUFFICIENT_DATA for every alarm
make watchdog-run ENV=dev                   # run the Glue cost guard now
make teardown ENV=dev                       # stop the job, empty the bucket, delete the stack
```

Things that trip people up:

- **Start the job before the simulator.** It reads from `latest` by default, so events sent before
  it is running are never processed (set `StartingPosition=trim_horizon` to replay the 24-hour
  Kinesis retention).
- **Confirm both subscription emails.** If you pass `EMAIL`, AWS sends one confirmation for the
  offers topic and one for the alert topic. Nothing arrives until you click them.
- **`EMAIL` and `PARAMS` are only needed when creating a stack or changing a value.** On an update,
  SAM sends `UsePreviousValue` for every parameter you leave out, so deployed values are kept.
- **Wait for `RUNNING`.** A streaming job can take a while to start. `make glue-status`
  shows the last 3 runs and any error.
- **Do not read the summary tables mid-run.** Each day is rebuilt with a delete followed by an
  insert, so a table can be briefly empty until `make batch-status` shows `SUCCEEDED`.
- **`make deploy` does not run `sam build`.** There is nothing to compile, and building would demand
  a local Python that matches the Lambda runtime. The template file is passed explicitly, so a stale
  `.aws-sam/build` copy is never deployed.
- **Run the scripts through `make`.** Calling `python -m geo_campaign...` directly needs
  `PYTHONPATH=src`.

## CI/CD

GitHub Actions deploys with **no stored AWS keys**: GitHub presents a short-lived OIDC token, and
the roles accept it only from `bigcatego/geo-campaign` (the deploy role only from a named GitHub
environment). The deploy role can run CloudFormation and nothing else; CloudFormation acts through
a separate service role limited to `geo-campaign-<env>-*` resource names.

| Trigger | What happens |
|---|---|
| Pull request | Lint, tests, `cfn-lint`, `actionlint`, Spark tests; then a read-only **infrastructure preview** comment (a change set that is shown and deleted, never executed) |
| Merge to `main` | Same checks, then deploy `dev`, upload the Glue script and run the **smoke tests** (stack, stream, state machine, watchdog, no alarms firing) |
| Manual run, `prod` | Same checks, then waits for a reviewer's approval before deploying `prod` |

One-time setup (about 15 minutes, `make bootstrap-cicd`): [docs/ci-cd-setup.md](docs/ci-cd-setup.md).
Design and its known limits: [ADR 0006](docs/adr/0006-cicd-with-oidc-and-service-role.md).

## Verification and results

### What has been proven on AWS

| Phase | Evidence |
|---|---|
| 1 | Events sent by the simulator read back from the Kinesis stream. |
| 2 | Live micro-batches validated, enriched, flagged and de-duplicated (log lines below). |
| 3 | One hand-inserted flagged customer produced exactly one `SENT` offer; re-inserting it created no second offer; the dead-letter queue stayed at 0. |
| 4 | The daily batch succeeded for 2026-12-17, and a second run of the same day changed nothing (below). |
| 5 | Not yet deployed. Covered by unit and template tests only. |

### Streaming job: real log lines

```
{"batch_id": 2, "events_in": 4780, "good": 4691, "quarantined": 89, "flags_new": 245, "flags_duplicate": 50}
{"batch_id": 3, "events_in": 6920, "good": 6777, "quarantined": 143, "flags_new": 161, "flags_duplicate": 242}
{"batch_id": 4, "events_in": 6740, "good": 6601, "quarantined": 139, "flags_new": 122, "flags_duplicate": 309}
```

About 2% of each batch is quarantined, which is the simulator's bad-record rate. `flags_duplicate`
grows while `flags_new` falls, because repeat visits are rejected by the conditional write. These
batches were larger than the simulator's steady 200 events per window because the job was catching
up on events still retained in Kinesis.

### Daily batch results (2026-12-17)

![Output of make batch-results for 2026-12-17](docs/images/batch-results.png)

The numbers check against each other, which is how the SQL was validated on real data:

| Check | Result |
|---|---|
| Quarantine rate | 376 of 18,860 events = 1.99% (the simulator injects 2%) |
| Segment totals | 11,287 + 5,412 + 1,785 = 18,484, equal to `good_events` in the quality row |
| Zone events | Store summary sums to 6,113 and segment summary sums to 6,113, from two independent queries |
| Towers | `towers_seen` totals 12, equal to the 12 tower-to-zone links in the reference data |
| Opt-in rate | Between 67% and 72% of unique customers in every store (70% configured) |
| Idempotency | After a second run of the same day: 5 store rows for 5 stores, 3 segment rows, 1 quality row |
| Run time | About 10 minutes, because the Iceberg writes run one after another |

Store S001 has far fewer events (435) than the others (1,300 to 1,500). That reflects the
simulator, whose random walk between nearest towers does not model population density, not a
pipeline fault.

### Reproduce the Phase 3 proof without Glue

Insert one flagged customer by hand. The stream, Lambda, offers table and SNS do the rest:

```bash
aws dynamodb put-item --region us-east-1 --table-name geo-campaign-dev-flagged-customers --item '{
  "pk":{"S":"TEST1#S001"},"customer_id":{"S":"TEST1"},"store_id":{"S":"S001"},
  "tower_id":{"S":"T001"},"event_id":{"S":"test-event-1"},
  "flagged_at":{"S":"2026-12-18T10:00:00.000"},
  "expires_at":{"N":"'$(( $(date +%s) + 86400 ))'"}}'
sleep 15 && make offers ENV=dev     # SENT: 1
```

Run the same command again: `make offers` must still say `SENT: 1`. Then delete the test items
from both tables (`flagged-customers` key `pk`, `offers` key `offer_id`).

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
| `summaries/<table>/` | Iceberg summary tables written by the daily batch (data and metadata) | never |
| `athena-results/` | Athena query output | 7 days |

**DynamoDB** (on-demand, encrypted with the project KMS key, TTL enabled)

| Table | Key | Purpose |
|---|---|---|
| `flagged-customers` | `pk = customer_id#store_id` | One item per customer per store per window. Stream (`NEW_IMAGE`) feeds the Lambda. Expires after `DedupTtlHours`. |
| `offers` | `offer_id = customer#store#event_id` | One item per offer with `status` `PENDING`, `SENT` or `SUPPRESSED_CAP`; expires after 30 days. Items with a `RATE#<hour>` key are the hourly send counters (expire after 2 hours). |

**Reference data** is generated, not committed (`data/reference/*.csv` is git-ignored):
1,000 customers (60% prepaid, 30% postpaid, 10% enterprise; 70% marketing opted-in), 50 towers,
5 stores with a 1 km radius, and a tower-to-store-zone map computed with the haversine formula.
Phone numbers exist only as a truncated SHA-256 hash.

**Glue Data Catalog and Athena** (database `geo_campaign_<env>`, workgroup `geo-campaign-<env>`)

| Table | Type | Contents |
|---|---|---|
| `enriched_events` | External, Parquet | Valid events. Partitions `dt` and `hr` come from the S3 path (partition projection), so there is no crawler and nothing to repair. |
| `quarantine_events` | External, Parquet | Rejected events with `reject_reason`. Partition `dt`. |
| `daily_quality` | Iceberg | One row per day: good rows, distinct good events, quarantined events. |
| `daily_store_summary` | Iceberg | Per day and store: zone events, unique customers, opted-in customers, towers seen. |
| `daily_segment_summary` | Iceberg | Per day and segment: events, zone events, unique customers. |

The workgroup enforces its result location and encryption and caps each query at 10 GB scanned.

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
| `AlertEmail` | empty | Optional email subscribed to the alert topic (`EMAIL=` on `make deploy` sets both emails). |
| `QuarantineRateThreshold` | `0.1` | The daily batch is blocked, and an alarm fires, above this quarantine fraction. |
| `BatchScheduleState` | `DISABLED` | `ENABLED` runs the daily batch at 00:30 UTC. Disabled so an idle stack raises no alerts. |
| `MaxStreamingHours` | `4` | The watchdog stops a Glue streaming run older than this. |
| `MonthlyBudgetUsd` | `25` | Account-wide monthly budget; alerts at 80% actual and 100% forecast. |

Simulator options: `--rate` (events/s, default 20), `--duration` (seconds, default 60, `0` = until
Ctrl-C), `--move-prob` (default 0.25), `--bad-rate` (default 0.02), `--seed` (default 42),
`--dry-run`, `--stream-name`, `--region`, `--ref-dir`.

Stack outputs used by the Makefile: `DataLakeBucketName`, `EventStreamName`,
`FlaggedCustomersTableName`, `OffersTableName`, `CampaignDlqUrl`, `BatchStateMachineArn`,
`DashboardUrl` and `WatchdogFunctionName`. Others: `StreamingJobName`, `CampaignFunctionName`,
`OffersTopicArn`, `BatchAlertTopicArn`, `AthenaWorkGroupName`, `GlueDatabaseName`, `DashboardName`,
`GlueJobRoleArn`, `DataKeyArn`, `EventStreamArn` and `FlaggedCustomersStreamArn`.

## Make targets

| Target | What it does |
|---|---|
| `install` | Install dev dependencies |
| `install-spark` | Optional: install PySpark for the Spark tests |
| `data` | Generate the synthetic reference CSVs locally |
| `lint` | `ruff check`, `ruff format --check`, `cfn-lint` on both templates |
| `test` | `pytest -q` |
| `validate` | `lint` then `test` (everything CI runs) |
| `simulate-dry` | Print events without touching AWS |
| `deploy` | Deploy the stack, then upload the Glue script. Optional `EMAIL=` and `PARAMS=` |
| `upload-script` | Push `glue/streaming_job.py` to the data lake |
| `upload-reference` | Push the reference CSVs to the data lake |
| `simulate` | Stream events into Kinesis until Ctrl-C |
| `glue-start` / `glue-stop` / `glue-status` | Start, stop and inspect the streaming job |
| `check` | What has landed in S3 and DynamoDB |
| `offers` | Offer counts by status |
| `lambda-logs` | Follow the campaign Lambda logs |
| `dlq` | Dead-letter queue depth |
| `batch-run` / `batch-status` / `batch-results` | Start the daily batch for `DATE`, inspect runs, show the summary tables |
| `alarms` | State of every alarm |
| `dashboard-url` | Print the CloudWatch dashboard URL |
| `watchdog-run` | Run the Glue cost guard now |
| `demo-reset` | Dev only: empty the flagged and offers tables so a demo produces fresh offers ([demo](docs/demo.md)) |
| `bootstrap-cicd` / `cicd-outputs` | One-time: create the GitHub OIDC roles, then print the values to store as GitHub variables |
| `smoke-test` | Run the post-deploy checks against the deployed stack |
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
| Step Functions + EventBridge instead of MWAA | Managed Airflow has a high fixed monthly cost; this is the AWS-native equivalent for one daily job |
| Athena partition projection, Iceberg summaries rebuilt per day | No crawler, and re-runs and backfills never duplicate rows ([ADR 0004](docs/adr/0004-daily-batch-design.md)) |
| Audit before publish | The quality row is computed first; summaries are only rebuilt if the day has data and an acceptable quarantine rate |
| Independent watchdog Lambda for the Glue job | A forgotten streaming run is the one realistic way to get a surprise bill ([ADR 0005](docs/adr/0005-observability-and-cost-guards.md)) |
| Alert topic encrypted with the project key, not the AWS-managed key | CloudWatch alarms and EventBridge cannot publish to a topic that uses the AWS-managed SNS key |

## Security

- One customer-managed KMS key (rotation on) encrypts S3, Kinesis, both DynamoDB tables, Athena
  query results and the alert topic. The offers topic uses the AWS-managed SNS key and the DLQ uses
  SQS-managed encryption. The key policy lets only CloudWatch, EventBridge and Budgets use the key
  for alerting, restricted to this account.
- The bucket blocks all public access, enforces owner-owned objects and denies non-TLS requests.
- IAM is scoped per resource. The Glue role reads only `reference/` and `glue-scripts/`, writes
  only `enriched/`, `quarantine/` and `checkpoints/`, and does `PutItem` on one table. The campaign
  Lambda writes only the offers table, publishes to its own topic and sends to its own DLQ. The
  batch state machine uses one Athena workgroup, one Glue database and the `summaries/` and
  `athena-results/` prefixes. The watchdog can list and stop runs of the one streaming job. The
  schedule role can start one state machine.
- The Athena workgroup enforces its settings and stops any query that would scan more than 10 GB.
- The batch date is strictly parsed before it becomes SQL, so no input can inject a statement.
- Guardrails are tested: `tests/test_template_guards.py` fails if an alarm has no alert action,
  the alert topic loses its key, or a wildcard resource appears outside a short allow-list of
  actions that AWS does not let you scope.
- CI/CD holds no long-lived credentials. Trust is an exact `StringEquals` on the repository and
  environment, pull requests from forks get no token, the deploy role can only pass one role (the
  CloudFormation service role), and `tests/test_bootstrap_guards.py` and `tests/test_workflows.py`
  fail if trust widens, a static key appears, an action is unpinned or prod becomes automatic.
- No raw phone numbers anywhere, and offers go only to opted-in customers.

Out of scope: account-level controls (CloudTrail, GuardDuty, AWS Config) and a network perimeter,
since every component is a managed service with no VPC.

## Cost

Approximate list prices for us-east-1; check current AWS pricing before relying on them.

| Component | Idle (stack deployed, nothing running) | While the demo runs |
|---|---|---|
| Kinesis, 1 provisioned shard | about $11/month ($0.015 per shard-hour) | plus under $0.05/day at 20 events/s |
| **Glue streaming job** | **$0** | **about $0.88/hour** (2 DPU at $0.44), billed per second |
| KMS key | $1/month | requests: cents |
| CloudWatch | alarms about $0.40/month, up to about $1.50/month for the 5 custom metrics once the job has run; first 3 dashboards free | cents (logs) |
| DynamoDB (on demand), S3, Lambda, SNS, SQS | cents; free tiers cover most of it | cents |
| Step Functions, Athena, EventBridge | well under $0.10/month for one daily run | cents |
| Budgets, Glue Data Catalog | first two budgets free; catalog under the free tier | |

- **Always-on dev stack: about $12 to $14 a month,** almost all of it the Kinesis shard. With
  `MonthlyBudgetUsd=10` that trips the budget's forecast alert, so tear down between sessions
  (`make teardown`) or raise the budget.
- **A 20-minute demo: about $0.30** of Glue time.
- **The one real risk is a forgotten Glue job** (about $21 a day). The watchdog stops any run older
  than 4 hours, so the worst case is about $3.50. The budget alert is the second net.

## Known limitations

From the ADRs, kept visible on purpose:

- **Truncated JSON loses its raw payload.** It arrives as an all-null row and is quarantined as
  `missing_fields`. Keeping raw bytes needs a separate raw archive (for example Firehose to S3).
- **Output is at-least-once.** A retried micro-batch can append duplicate Parquet files. Events
  are deduplicated by `event_id` within a batch, and the daily batch deduplicates across batches.
- **The notification cap can undercount by one** if the Lambda crashes between the counter
  increment and the publish. Acceptable for marketing messages, not for payments.
- **DynamoDB writes from the Glue job run on the driver.** Fine at this scale; they would move to
  `foreachPartition` at much larger volume.
- **A summary day is briefly empty during a re-run.** Delete and insert are two commits. A single
  `MERGE` would close the gap at the price of more complex SQL.
- **The daily batch takes about 10 minutes.** The Iceberg writes run in sequence; the store and
  segment summaries are independent and could run in a `Parallel` state.
- **Iceberg writes make small files.** Compaction would be needed at real volume.
- **The simulator is not density-weighted,** so store traffic is uneven (see the results above).
- **Lake Formation.** If an account enforces Lake Formation permissions, Athena needs grants as
  well as IAM (see Troubleshooting).
- **Alarms, the budget and the watchdog have not yet been exercised on AWS** (the dashboard and its
  metrics have).

## Roadmap (pending)

The seven planned phases are done. What would come next:

- **Candidates:** a raw-event archive, parallel summary builds, a density-weighted simulator.

## Repository layout

```
.
├── template.yaml                 # SAM / CloudFormation: all infrastructure
├── Makefile                      # developer and operations commands
├── glue/streaming_job.py         # Glue streaming job (pure functions + Glue wiring)
├── statemachine/daily_batch.asl.json  # Step Functions definition (SQL inline)
├── src/geo_campaign/
│   ├── campaign_handler.py       # Lambda: stream record -> offer -> SNS
│   ├── batch_dates.py            # Lambda: report date and SQL literals for the batch
│   ├── glue_watchdog.py          # Lambda: stops over-long Glue streaming runs
│   ├── athena_query.py           # run one Athena query from the CLI
│   ├── smoke_test.py             # post-deploy health checks
│   ├── changeset_report.py       # change set -> pull-request comment
│   ├── simulator.py              # event generator (Kinesis or --dry-run)
│   ├── reference_data.py         # synthetic customers, towers, stores, zones
│   ├── schema.py                 # event contract and validation
│   └── geo.py                    # haversine distance
├── bootstrap/github-oidc.yaml    # one-time: GitHub OIDC provider, deploy and service roles
├── tests/                        # handler, simulator, reference data, Spark job, batch SQL, guardrails for template, bootstrap and workflows
├── data/reference/               # generated CSVs (git-ignored)
├── docs/adr/                     # architecture decision records 0001 to 0006
├── docs/ci-cd-setup.md           # one-time CI/CD setup guide
├── docs/demo.md                  # live demo runbook
├── docs/images/                  # architecture diagram (SVG + PNG) and screenshots
└── .github/workflows/            # ci, pr-preview, deploy (+ reusable _deploy), CODEOWNERS, dependabot
```

## Testing and CI

`make validate` runs the same checks as CI: `ruff check`, `ruff format --check`, `cfn-lint
template.yaml` and `pytest`. CI runs on every pull request and push to `main`, on Python 3.10 and
3.12 with Java 17, PySpark, DuckDB and sqlglot, so all 138 tests run (the Spark tests in both ANSI modes). The workflow files are linted with `actionlint`. The Glue job's logic lives in
pure functions (`transform`, `extract_flags`, `write_flags`) so it can be unit-tested without the
Glue runtime; the Lambda handlers are tested with stubbed AWS clients.

The daily batch SQL is tested three ways: the state machine's structure (every failure path
alerts, the quality gate sits before publishing), a parse in the Athena dialect, and execution
against sample data in DuckDB (aggregation, de-duplication and idempotent re-runs). Template
tests check the guardrails listed under Security and that the dashboard JSON is valid.

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `make check` shows zero objects everywhere | The job is not running, or it started after the simulator. Check `make glue-status`, start the job, then run the simulator. |
| Glue run `FAILED` with `AccessDenied` on `..._$folder$` | The S3 filesystem writes empty directory marker objects at the bucket root. The template grants these (`enriched_$folder$`, `quarantine_$folder$`, `checkpoints_$folder$`); redeploy with `make deploy`. |
| Glue run shows `STOPPED` with no error | The run was stopped (by `make glue-stop`, `make teardown` or the console). Start a new one with `make glue-start`. |
| Offers recorded but no email | The SNS subscription is unconfirmed, or the hourly cap was reached (`make offers` shows `SUPPRESSED_CAP`). |
| `make dlq` is above 0 | A stream batch failed all retries. Read `make lambda-logs` for the exception; the queue message identifies the failed batch (stream shard and sequence numbers), not the record itself. |
| `make batch-results` shows empty summary tables | A run is in progress (each day is deleted then re-inserted), or the day has no data in `enriched/`. Wait for `make batch-status` to show `SUCCEEDED`. |
| Batch `FAILED` with `DataQualityGateFailed` | The gate did its job: the day had no data or too much was quarantined. An alert was sent and the previous summaries are untouched. |
| Batch `FAILED` for another reason | Read the failing step: `aws stepfunctions get-execution-history --execution-arn <arn> --reverse-order --max-items 6`. |
| `Insufficient Lake Formation permission(s)` | Lake Formation console, Data Catalog settings: tick "Use only IAM access control", or grant the state machine role access. |
| Stack update ends in `UPDATE_ROLLBACK_COMPLETE` | The stack is unchanged. Find the cause with `aws cloudformation describe-stack-events --stack-name geo-campaign-dev --query "StackEvents[?ResourceStatus=='CREATE_FAILED' \|\| ResourceStatus=='UPDATE_FAILED'].[LogicalResourceId,ResourceStatusReason]" --output text`, fix it and redeploy. |
| `Not authorized to perform sts:AssumeRoleWithWebIdentity` in a workflow | The OIDC subject does not match the role: the job must run in the `dev`/`prod` environment and the repository must be exactly `bigcatego/geo-campaign`. Forks never get a token. |
| CI deploy fails with `is not authorized to perform: <service>:<Action>` | The CloudFormation service role is missing that action. Add it to `CfnServiceRole` in `bootstrap/github-oidc.yaml`, run `make bootstrap-cicd`, rerun the job. |
| `ModuleNotFoundError: geo_campaign` | Run through `make`, or prefix the command with `PYTHONPATH=src`. |
| No alert emails | Pass `EMAIL=` on every deploy and confirm both subscription emails. |
| New `make` targets are missing, or deploy says "No changes" | The terminal is in an old copy of the project. Check `pwd -P`; a folder moved to the Trash keeps working in an open terminal. |
