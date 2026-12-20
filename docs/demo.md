# Live demo: from first event to inbox (about 25 minutes, about $0.30)

What it shows: a simulated telecom event stream is validated and enriched, customers near a
store are flagged once, an offer email arrives, and a daily batch publishes summaries. Nothing
is faked: every step below runs on AWS.

**Before you start:** the stack is deployed (merge to `main`, or `make deploy`), your alert email
subscriptions are confirmed, and the reference data is uploaded (`make upload-reference ENV=dev`).
Use three terminals in the repository root.

## 1. Reset (10 seconds)
```bash
make demo-reset ENV=dev        # empties the flagged and offers tables (dev only)
```
Without this, customers flagged earlier today are inside their 24-hour dedup window and would
not produce new offers. It also resets the hourly email cap.

## 2. Start the streaming job (1 to 2 minutes)
```bash
make glue-start ENV=dev
make glue-status ENV=dev       # repeat until RUNNING
```
Start Glue before the simulator: the job begins at `latest`.

## 3. Send events (terminal 2)
```bash
make simulate ENV=dev          # 20 events/s, about 2% deliberately malformed
```

## 4. Watch it work (terminal 3)
```bash
aws logs tail /aws-glue/jobs/output --region us-east-1 --since 5m --follow
```
Each micro-batch prints one JSON line: `events_in`, `good`, `quarantined`, `flags_new`,
`flags_duplicate`. Expect `quarantined` near 2% of `events_in`, `flags_new` high in the first
batches, then `flags_duplicate` taking over as the same customers reappear (the dedup window at work).

**Say:** "A conditional write in DynamoDB decides, atomically, whether this customer already got
an offer for this store today. The same write is what triggers the Lambda."

## 5. The inbox (within about 15 seconds of the first flags)
```bash
make offers ENV=dev            # SENT climbs to 20, then SUPPRESSED_CAP
```
At most 20 emails arrive per hour (`MaxNotificationsPerHour`); further offers are recorded as
`SUPPRESSED_CAP`, so a demo cannot flood an inbox.

## 6. The operations view
```bash
make dashboard-url ENV=dev     # throughput, quarantine %, lag, new vs duplicate flags
make alarms ENV=dev            # all OK
```

## 7. Stop paying (important)
```bash
# Ctrl-C the simulator, then:
make glue-stop ENV=dev
make glue-status ENV=dev       # STOPPED
```
If you forget, the watchdog stops the job after 4 hours (cost: about $3.50 instead of about $21 a day).

## 8. The daily batch (about 10 minutes, so start it and talk while it runs)
```bash
make batch-run ENV=dev         # defaults to today (UTC)
make batch-status ENV=dev      # SUCCEEDED
make batch-results ENV=dev     # quality row, per-store and per-segment summaries
make batch-run ENV=dev         # run it again: the numbers do not change (idempotent)
```

**Say:** "The quality gate runs first and blocks publishing if there is no data or too much was
quarantined. Each day is rebuilt with delete-then-insert on Iceberg tables, so re-runs and
backfills never duplicate rows."

## 9. Wrap up
Show the pull-request preview comment and a green Deploy run (Actions tab): no AWS keys are stored
in GitHub, and prod needs a human approval. To avoid idle cost afterwards:
```bash
make teardown ENV=dev          # empties the bucket, deletes the stack
```
The next merge to `main` recreates the stack; run `make upload-reference ENV=dev` once afterwards.

## Screenshots worth capturing
| File | What |
|---|---|
| `docs/images/demo-batch-log.png` | The `aws logs tail` output showing batches |
| `docs/images/demo-offers.png` | `make offers` with SENT and SUPPRESSED_CAP |
| `docs/images/demo-email.png` | One offer email (blur your address) |
| `docs/images/dashboard.png` | The dashboard while the job runs (already in the repo) |
| `docs/images/batch-results.png` | Summary tables (already in the repo) |
| `docs/images/ci-deploy.png` | A green Deploy run with smoke tests |
