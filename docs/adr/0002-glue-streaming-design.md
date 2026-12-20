# ADR 0002: Glue streaming job design and known trade-offs

Status: accepted

## Decisions
- **Glue 5.0 (Spark 3.5), `foreachBatch`, 10-second micro-batches.** Spark Structured
  Streaming was a project goal; Glue runs it without managing a cluster.
- **Reference data is reloaded every micro-batch.** The CSVs are tiny, so a re-read is
  cheap, and updated customer/zone data is picked up without restarting the job.
- **Broadcast joins only.** Customers, towers and the tower-to-zone map are small, so
  every join is a broadcast hash join with no shuffle.
- **All event fields are read as STRING** with an explicit schema, so bad values reach our
  own validation (reason-coded quarantine) instead of being nulled silently by a typed schema.
- **DynamoDB writes happen on the driver, after in-batch dedupe.** One flag per
  customer+store per batch is a handful of conditional `PutItem` calls, so a single process is
  simpler and testable. At much larger scale this would move to `foreachPartition`.

- **Tolerant parsing, so Spark upgrades are safe.** The transform uses `try_to_timestamp` and
  `try_cast`, which return NULL for bad input in every Spark mode. Spark 4 enables ANSI mode by
  default, where `to_timestamp` and `cast` raise instead; the tests run in both modes.

## Known trade-offs
- **Truncated JSON loses its raw payload.** The connector parses JSON with our schema, so a
  truncated record is expected to arrive as an all-null row, which we quarantine as
  `missing_fields` (with arrival time). Preserving raw bytes needs a separate raw archive of
  the stream (for example Kinesis Firehose to S3); candidate for Phase 5.
- **At-least-once output.** A retried micro-batch can append duplicate Parquet files. We
  dedupe by `event_id` within a batch; the Phase 4 batch job dedupes across batches.
- **Idle cost.** A streaming job needs at least 2 workers and bills per second while
  running, so it is started and stopped explicitly (`make glue-start`, `make glue-stop`).
