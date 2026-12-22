# Real-time location-based campaign pipeline

A serverless-first AWS pipeline that ingests simulated telecom tower events, flags opted-in
customers who connect to a tower near one of our stores, and sends a (simulated) offer in near
real time, at most once per customer, store and time window. A scheduled batch job turns each
day's events into summary tables.

It is a portfolio project built to show production habits end to end: infrastructure as code,
idempotent and replay-safe processing, encryption by default, cost controls, tests and CI.
All data is synthetic.

![Architecture of the whole system: CI/CD, real-time path, daily batch, operations and security](docs/images/architecture.svg)

## Status

| Phase | Scope | Status |
|---|---|---|
| 1 | Foundation: SAM template, KMS, S3, Kinesis, DynamoDB, simulator, CI | Verified on AWS |
| 2 | Glue streaming job ([ADR 0002](docs/adr/0002-glue-streaming-design.md)) | Verified on AWS |
| 3 | Campaign trigger: Streams, Lambda, offers, SNS, DLQ ([ADR 0003](docs/adr/0003-offer-idempotency-and-notification-cap.md)) | Verified on AWS. A live Glue-to-inbox demo is still to do |
| 4 | Daily batch: Scheduler, Step Functions, Athena, Iceberg ([ADR 0004](docs/adr/0004-daily-batch-design.md)) | Verified on AWS, including an idempotent re-run ([results](#daily-batch-results-2026-12-17)) |
| 5 | Observability and cost control ([ADR 0005](docs/adr/0005-observability-and-cost-guards.md)) | Deployed; dashboard and metrics verified. Alarms and watchdog not yet exercised |
| 6 | Continuous deployment with GitHub Actions and OIDC ([ADR 0006](docs/adr/0006-cicd-with-oidc-and-service-role.md), [setup](docs/ci-cd-setup.md)) | Verified: a merge to `main` deployed `dev` and the smoke tests passed |
| 7 | Architecture diagram, cost table, demo runbook ([demo](docs/demo.md)) | Done. A recorded live run is still to capture |

## Run it end to end

![End-to-end run flow: prepare locally, deploy, run the pipeline, summarise and finish](docs/images/execution-flow.svg)

**Prerequisites:** Python 3.10 or newer. For AWS: the AWS CLI with credentials and the AWS SAM CLI.
The default region is `us-east-1` (`REGION=...` to change it). Every AWS command takes `ENV=dev`
(the default).

### 1. Prepare locally (no AWS needed)

```bash
make install
make data            # 1,000 customers, 50 towers, 5 stores -> data/reference/*.csv
make validate        # ruff + cfn-lint + pytest, the same checks as CI
```

**Decision:** continue only when `make validate` passes. `make install-spark` additionally enables
the Spark transform tests (needs Java 11, 17 or 21); CI always runs them.

### 2. Deploy the stack

**Decision: how to deploy?**

| Path | When to use it | What happens |
|---|---|---|
| Merge to `main` | Normal route; needs the one-time [CI/CD setup](docs/ci-cd-setup.md) (`make bootstrap-cicd`, about 15 minutes) | Checks, then deploy `dev`, upload the Glue script, run the smoke tests |
| Manual run, `prod` | Production | Same checks, then waits for a reviewer's approval |
| `make deploy` | No CI/CD set up, or a quick local deploy | Deploys the stack and uploads the Glue script |

```bash
make deploy ENV=dev EMAIL=you@example.com PARAMS="MonthlyBudgetUsd=10"   # EMAIL and PARAMS optional
```

**Decision: alert emails?** Pass `EMAIL=` to subscribe one address to both the offers topic and the
alert topic, then confirm **both** subscription emails; nothing arrives until you do. `EMAIL` and
`PARAMS` are only needed when creating the stack or changing a value; on an update, previous values
are kept.

### 3. Run the pipeline

```bash
make upload-reference ENV=dev     # customers, towers, zones -> S3
make glue-start ENV=dev           # start the streaming job (billed per second)
make glue-status ENV=dev          # repeat until RUNNING
make simulate ENV=dev             # second terminal; Ctrl-C to stop
```

**Order matters:** the job reads from `latest`, so events sent before it is `RUNNING` are never
processed. To replay the 24-hour Kinesis retention instead, deploy with
`StartingPosition=trim_horizon`.

Check the result:

```bash
make check ENV=dev                # objects in enriched/ and quarantine/, flagged customers
make offers ENV=dev               # SENT, then SUPPRESSED_CAP once the hourly cap is reached
make dlq ENV=dev                  # dead-letter queue depth, expected 0
```

### 4. Summarise and finish

**Decision: run the daily batch?** It works on any day with data in `enriched/`, with or without the
Glue job running. On a schedule it is off by default (`BatchScheduleState=ENABLED` turns on 00:30 UTC).

```bash
make batch-run ENV=dev DATE=2026-12-17       # about 10 minutes
make batch-status ENV=dev                    # wait for SUCCEEDED
make batch-results ENV=dev DATE=2026-12-17   # quality row, per-store and per-segment summaries
```

Do not read the summaries while a run is in progress: each day is deleted and re-inserted.

**Decision: keep the stack?**

```bash
make glue-stop ENV=dev            # pause: stops Glue billing, stack stays (about $12 to $14 a month idle)
make teardown ENV=dev             # remove everything: stops the job, empties the bucket, deletes the stack
```

Operations views at any time: `make dashboard-url`, `make alarms`, `make watchdog-run`.
For a presentable 25-minute run, follow the [demo runbook](docs/demo.md).

## How an event flows

![Decisions an event passes through: validity, store zone and opt-in, dedup, hourly cap, and the daily quality gate](docs/images/event-flow.svg)

- **Validate.** Bad records go to `quarantine/` with a reason code (`missing_fields`, `bad_timestamp`,
  `unknown_tower`, `unknown_customer`). Every valid event is appended to `enriched/` as Parquet
  partitioned by date and hour, whether or not it is in a zone.
- **Flag once.** Opted-in customers inside a store zone are written to DynamoDB with a conditional
  write, so a customer is flagged once per store per TTL window (24 hours by default). A rejected
  write means "already offered".
- **Offer at most once.** The flagged table's stream invokes the campaign Lambda for new or changed
  items only. Offers are keyed by `customer#store#event_id`, so a redelivered record cannot create a
  second one. Beyond the hourly cap an offer is stored as `SUPPRESSED_CAP` and nothing is sent.
  Failures are retried 3 times, then land in an SQS dead-letter queue.
- **Gate the daily batch.** Athena first computes a quality row. If there is no data, or the
  quarantine rate is above the threshold, the workflow alerts and stops; otherwise it rebuilds the
  per-store and per-segment Iceberg summaries (delete then insert per day, deduplicated by
  `event_id`), so any day can be re-run safely.
- **Watch the cost.** A watchdog Lambda stops streaming runs older than 4 hours. Alarms, a dashboard
  and a budget alert report to one SNS alert topic.

## Decisions to make: configuration

Pass these through `PARAMS="Name=value ..."` on `make deploy` (defaults in `template.yaml`).

| Parameter | Default | Meaning |
|---|---|---|
| `Environment` | `dev` | `dev` or `prod`. Prod enables DynamoDB point-in-time recovery. |
| `ProjectName` | `geo-campaign` | Prefix for all resource names. |
| `KinesisShardCount` | `1` | Provisioned shards (1 to 4). |
| `StartingPosition` | `latest` | Where the job starts reading: `latest` or `trim_horizon`. |
| `DedupTtlHours` | `24` | One offer per customer per store within this window. |
| `BatchWindowSize` | `10 seconds` | Micro-batch interval. |
| `MaxNotificationsPerHour` | `20` | Cap on real SNS notifications per hour. |
| `NotificationEmail` / `AlertEmail` | empty | Optional emails for offers and alerts (`EMAIL=` sets both). |
| `QuarantineRateThreshold` | `0.1` | The daily batch is blocked, and an alarm fires, above this quarantine fraction. |
| `BatchScheduleState` | `DISABLED` | `ENABLED` runs the daily batch at 00:30 UTC. |
| `MaxStreamingHours` | `4` | The watchdog stops a Glue streaming run older than this. |
| `MonthlyBudgetUsd` | `25` | Account-wide monthly budget; alerts at 80% actual and 100% forecast. |

Simulator options: `--rate` (events/s, default 20), `--duration` (seconds, default 60, `0` = until
Ctrl-C), `--move-prob` (0.25), `--bad-rate` (0.02), `--seed` (42), `--dry-run`, `--stream-name`,
`--region`, `--ref-dir`. Run it through `make`, or prefix `PYTHONPATH=src`.

## Cost

Approximate list prices for us-east-1; check current AWS pricing before relying on them.

| Component | Idle (stack deployed, nothing running) | While the demo runs |
|---|---|---|
| Kinesis, 1 provisioned shard | about $11/month | plus under $0.05/day at 20 events/s |
| **Glue streaming job** | **$0** | **about $0.88/hour** (2 DPU), billed per second |
| KMS key | $1/month | cents |
| CloudWatch | about $0.40/month for alarms, up to about $1.50/month for custom metrics | cents |
| DynamoDB, S3, Lambda, SNS, SQS, Step Functions, Athena, EventBridge, Budgets, Data Catalog | cents; free tiers cover most of it | cents |

- **Always-on dev stack: about $12 to $14 a month,** almost all of it the Kinesis shard. With
  `MonthlyBudgetUsd=10` that trips the budget's forecast alert, so tear down between sessions or
  raise the budget.
- **A 20-minute demo: about $0.30** of Glue time.
- **The one real risk is a forgotten Glue job** (about $21 a day). The watchdog stops any run older
  than 4 hours, so the worst case is about $3.50. The budget alert is the second net.

## Security

- One customer-managed KMS key (rotation on) encrypts S3, Kinesis, both DynamoDB tables, Athena
  results and the alert topic. The bucket blocks public access and denies non-TLS requests.
- IAM is scoped per resource: each role reaches only the prefixes, tables, topics and workgroup it
  needs. The batch date is strictly parsed before it becomes SQL.
- CI/CD holds no long-lived credentials: GitHub's short-lived OIDC token is accepted only from
  `bigcatego/geo-campaign` (the deploy role only from a named environment), forks get no token, and
  CloudFormation acts through a service role limited to `geo-campaign-<env>-*` names. Actions are
  pinned to commit SHAs, and prod is manual only.
- No raw phone numbers anywhere (hash only), and offers go only to opted-in customers.
- Guardrail tests (`tests/test_template_guards.py`, `test_bootstrap_guards.py`, `test_workflows.py`)
  fail if an alarm has no alert action, trust widens, a static key or unpinned action appears, a
  wildcard resource is added outside a short allow-list, or prod becomes automatic.

Out of scope: account-level controls (CloudTrail, GuardDuty, AWS Config) and a network perimeter,
since every component is a managed service with no VPC.

## Verification and results

| Phase | Evidence on AWS |
|---|---|
| 1 | Events sent by the simulator read back from the Kinesis stream. |
| 2 | Live micro-batches validated, enriched, flagged and de-duplicated; about 2% quarantined, matching the simulator's bad-record rate. |
| 3 | One flagged customer produced exactly one `SENT` offer; re-inserting it created no second offer; the dead-letter queue stayed at 0. |
| 4 | The daily batch succeeded for 2026-12-17, and a second run of the same day changed nothing. |
| 5 | Deployed; dashboard and custom metrics verified. Alarms and watchdog covered by unit and template tests only. |

### Daily batch results (2026-12-17)

![Output of make batch-results for 2026-12-17](docs/images/batch-results.png)

| Check | Result |
|---|---|
| Quarantine rate | 376 of 18,860 events = 1.99% (the simulator injects 2%) |
| Segment totals | 11,287 + 5,412 + 1,785 = 18,484, equal to `good_events` in the quality row |
| Zone events | Store and segment summaries both sum to 6,113, from two independent queries |
| Towers | `towers_seen` totals 12, equal to the 12 tower-to-zone links in the reference data |
| Opt-in rate | Between 67% and 72% of unique customers in every store (70% configured) |
| Idempotency | After a second run of the same day: 5 store rows, 3 segment rows, 1 quality row |

## Reference

### Event contract

```json
{"event_id": "uuid", "customer_id": "C00042", "tower_id": "T017",
 "event_type": "handover", "ts": "2026-12-15T17:16:54.245Z"}
```

All five fields are required. `event_type` is `attach`, `handover` or `periodic_update`; `ts` is a
UTC ISO-8601 timestamp with milliseconds and a trailing `Z`. `src/geo_campaign/schema.py` defines the
rules and the Glue job applies the same ones in Spark.

### Data stores

**S3 data lake** (`geo-campaign-<env>-lake-<account>-<region>`)

| Prefix | Contents | Expires |
|---|---|---|
| `reference/<name>/<name>.csv` | customers, towers, tower_zones | never |
| `glue-scripts/` | the streaming job script | never |
| `enriched/dt=YYYY-MM-DD/hr=H/` | valid events, Parquet | 30 days |
| `quarantine/dt=YYYY-MM-DD/` | rejected events with `reject_reason`, Parquet | 14 days |
| `checkpoints/` | Spark streaming checkpoints | never |
| `summaries/<table>/` | Iceberg summary tables | never |
| `athena-results/` | Athena query output | 7 days |

**DynamoDB** (on-demand, project KMS key, TTL enabled)

| Table | Key | Purpose |
|---|---|---|
| `flagged-customers` | `pk = customer_id#store_id` | One item per customer per store per window; its stream feeds the Lambda. |
| `offers` | `offer_id = customer#store#event_id` | One item per offer (`PENDING`, `SENT`, `SUPPRESSED_CAP`), expires after 30 days. `RATE#<hour>` items are the hourly send counters. |

**Glue Data Catalog and Athena** (database `geo_campaign_<env>`, workgroup `geo-campaign-<env>`, 10 GB scan cap per query)

| Table | Type | Contents |
|---|---|---|
| `enriched_events`, `quarantine_events` | External, Parquet | Valid and rejected events; partitions come from the S3 path (partition projection, no crawler). |
| `daily_quality` | Iceberg | One row per day: good rows, distinct good events, quarantined events. |
| `daily_store_summary` | Iceberg | Per day and store: zone events, unique and opted-in customers, towers seen. |
| `daily_segment_summary` | Iceberg | Per day and segment: events, zone events, unique customers. |

### Design decisions

| Decision | Why |
|---|---|
| Tower to store-zone lookup precomputed with haversine | The streaming job does a cheap broadcast join instead of per-event geometry |
| DynamoDB conditional write for dedup | One mechanism handles dedup and campaign trigger ([ADR 0001](docs/adr/0001-dedup-with-conditional-writes.md)) |
| Glue 5.0 `foreachBatch`, broadcast joins, reference data reloaded per micro-batch | No shuffle, and reference updates need no restart |
| All event fields read as strings | Bad values get a reason code instead of being silently nulled |
| Offers keyed by triggering event, hourly cap, DLQ | Stream delivery is at-least-once; protects inboxes and cost |
| Step Functions + EventBridge instead of MWAA | Managed Airflow has a high fixed monthly cost for one daily job |
| Athena partition projection, Iceberg summaries rebuilt per day | No crawler, and re-runs and backfills never duplicate rows |
| Audit before publish | Summaries are only rebuilt if the day has data and an acceptable quarantine rate |
| Independent watchdog Lambda | A forgotten streaming run is the one realistic way to get a surprise bill |
| Alert topic encrypted with the project key | CloudWatch alarms and EventBridge cannot publish to a topic using the AWS-managed SNS key |

### Known limitations

- Truncated JSON loses its raw payload; it is quarantined as `missing_fields`.
- Output is at-least-once: a retried micro-batch can append duplicate Parquet files, which the daily
  batch deduplicates by `event_id`.
- The notification cap can undercount by one if the Lambda crashes between the counter increment and
  the publish.
- Glue's DynamoDB writes run on the driver, which is fine at this scale.
- A summary day is briefly empty during a re-run (delete and insert are two commits). The batch takes
  about 10 minutes because the Iceberg writes run in sequence.
- Iceberg writes make small files; compaction would be needed at real volume.
- The simulator is not density-weighted, so store traffic is uneven (S001 has far fewer events).
- If an account enforces Lake Formation permissions, Athena needs grants as well as IAM.
- Alarms, the budget and the watchdog have not yet been exercised on AWS.

### Make targets

| Target | What it does |
|---|---|
| `install`, `install-spark`, `data` | Dev dependencies, optional PySpark, synthetic reference CSVs |
| `lint`, `test`, `validate` | `ruff` + `cfn-lint`, `pytest`, both (everything CI runs) |
| `simulate-dry` | Print events without touching AWS |
| `deploy`, `upload-script`, `upload-reference` | Deploy and upload the Glue script, push the script, push reference data |
| `glue-start`, `glue-stop`, `glue-status` | Start, stop and inspect the streaming job |
| `simulate`, `check`, `offers`, `dlq`, `lambda-logs` | Send events and inspect results |
| `batch-run`, `batch-status`, `batch-results` | Run and inspect the daily batch for `DATE` |
| `alarms`, `dashboard-url`, `watchdog-run` | Operations views and the cost guard |
| `demo-reset` | Dev only: empty the flagged and offers tables so a demo produces fresh offers |
| `bootstrap-cicd`, `cicd-outputs`, `smoke-test` | One-time OIDC roles, GitHub variable values, post-deploy checks |
| `teardown` | Stop the job, empty the bucket, delete the stack |

### Repository layout

```
.
├── template.yaml                 # SAM / CloudFormation: all infrastructure
├── Makefile                      # developer and operations commands
├── glue/streaming_job.py         # Glue streaming job (pure functions + Glue wiring)
├── statemachine/daily_batch.asl.json  # Step Functions definition (SQL inline)
├── src/geo_campaign/             # Lambdas, simulator, reference data, schema, CLI helpers
├── bootstrap/github-oidc.yaml    # one-time: GitHub OIDC provider, deploy and service roles
├── tests/                        # handlers, Spark job, batch SQL, template/bootstrap/workflow guardrails
├── docs/                         # ADRs 0001 to 0006, CI/CD setup, demo runbook, diagrams
└── .github/                      # workflows (ci, pr-preview, deploy), CODEOWNERS, dependabot
```

### Testing and CI

`make validate` runs `ruff check`, `ruff format --check`, `cfn-lint template.yaml` and `pytest`. CI
runs it on every pull request and push to `main`, on Python 3.10 and 3.12 with Java 17, PySpark,
DuckDB and sqlglot, so all 138 tests run, and lints the workflow files with `actionlint`. The Glue
job's logic lives in pure functions and the Lambda handlers are tested with stubbed AWS clients. The
daily batch SQL is tested for structure, parsed in the Athena dialect and executed against sample
data in DuckDB.
