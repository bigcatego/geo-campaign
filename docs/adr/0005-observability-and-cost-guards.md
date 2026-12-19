# ADR 0005: Observability and cost guards

Status: accepted

## Context
The pipeline has one expensive component (a Glue streaming job that bills per second until
stopped) and several places where failures are silent (stream lag, bad-data spikes, dead letters).

## Decisions
- **Independent watchdog for the streaming job.** A Lambda runs every 15 minutes and stops any
  run older than `MaxStreamingHours` (default 4), then publishes an alert. It can only stop this
  one job (resource-scoped IAM). A forgotten run would otherwise cost roughly $21 a day.
- **The job publishes its own metrics.** Each micro-batch sends `EventsIn`, `Good`,
  `Quarantined`, `FlagsNew` and `FlagsDuplicate` to the `GeoCampaign/Streaming` namespace.
  Metric filters on Glue's log group were rejected because that group is created by Glue, not
  by this stack, which would make a fresh deploy fail. Publishing never fails the batch.
- **One alert topic, encrypted with the project KMS key.** CloudWatch alarms and EventBridge
  cannot publish to topics encrypted with the AWS-managed SNS key, so the key policy allows
  those services (and Budgets), conditioned on this account.
- **Alarm set:** campaign Lambda errors, dead-letter queue not empty, stream consumer more than
  5 minutes behind, quarantine rate above the same threshold the daily batch gate uses, plus an
  EventBridge rule for Glue job FAILED/TIMEOUT/ERROR.
- **`TreatMissingData: notBreaching` on all alarms.** A stopped job emits no metrics; that is
  normal for a dev stack and must not page anyone.
- **Budget alert at 80% actual and 100% forecast.** It is account-wide: filtering by project
  needs cost-allocation tags to be activated first.
- **Guardrails as tests.** `tests/test_template_guards.py` reads the template and fails if an
  alarm has no action, the alert topic loses its CMK, a wildcard resource appears outside an
  allow-list, or the dashboard JSON breaks.

## Not done (deliberately)
Composite alarms, X-Ray tracing, per-event metrics, and Glue's own `glue.*` metrics on the
dashboard. These are reasonable next steps but add noise for a single-environment project.
