# ADR 0004: Daily batch with Step Functions, Athena and Iceberg summaries

Status: accepted

## Context
A daily job must turn the enriched Parquet events into summary tables (activity per store,
per segment, and a data-quality record). It has to be safe to re-run, because Glue's
S3 appends are at-least-once and any single day may need rebuilding.

## Decisions
- **Step Functions with the native Athena integration, scheduled by EventBridge Scheduler.**
  There is no orchestration code to run or patch. The workflow is a definition file, and a
  daily job does not justify MWAA's fixed monthly cost.
- **Partition projection instead of a crawler.** The `enriched_events` table derives its
  `dt`/`hr` partitions from the S3 path, so new data is queryable immediately and nothing
  needs `MSCK REPAIR`.
- **Iceberg summary tables with DELETE + INSERT per report date.** A re-run replaces that
  day's rows atomically, so reruns and backfills never duplicate data. Plain external Parquet
  tables cannot be overwritten from Athena SQL.
- **Deduplicate by `event_id` inside every summary query** (`row_number()`), covering the
  duplicate files a retried Glue micro-batch can leave behind.
- **Audit before publish.** The quality row is computed first; the summary tables are only
  rebuilt if there is data and the quarantine rate is within the threshold. A failed gate sends
  an alert and leaves yesterday's published tables untouched.
- **SQL date literals come from a Lambda.** Step Functions cannot do date maths and quoting
  inside its string templates is fragile, so a small validated function returns
  `DATE '2026-12-17'` style literals. Because the date is strictly parsed, no input can inject SQL.
- **Schedule is DISABLED by default.** An idle dev stack has no events, so every run would
  correctly fail the quality gate and send an alert.

## Consequences
- The state machine's SQL is covered by tests: structure checks, an Athena-dialect parse, and
  execution against sample data in DuckDB (aggregation, dedup, idempotent reruns).
- Athena DDL for the Iceberg tables runs as the first workflow step (`CREATE TABLE IF NOT
  EXISTS`), so those tables live outside CloudFormation. Deleting the Glue database removes them.
- Iceberg DML writes small files; compaction (`OPTIMIZE`) would be needed at real volume.
- If Lake Formation is enforcing permissions in the account, the role needs Lake Formation
  grants as well as IAM, or Athena reports "Insufficient Lake Formation permission(s)".
