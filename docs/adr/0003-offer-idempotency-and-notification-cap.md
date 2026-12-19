# ADR 0003: Idempotent offers and a notification cap

Status: accepted

## Context
The campaign Lambda is triggered by a DynamoDB stream, which delivers at least once.
Separately, one Glue micro-batch in testing produced 245 new flags, so "one email per flag"
would flood a subscriber and run up SNS cost during demos.

## Decision
- Every offer is written to an offers table with a conditional put keyed by
  `customer#store#event_id`. A redelivered stream record finds the key and is skipped.
- Before publishing, the Lambda takes a slot from a per-hour counter item (atomic `ADD` with a
  condition). Beyond `MaxNotificationsPerHour` the offer is kept as `SUPPRESSED_CAP` and
  nothing is published. Counters and offers share one table (items are distinguished by key
  prefix `RATE#`) and expire through TTL.
- Failures are reported per record (`ReportBatchItemFailures`); after 3 retries a record goes
  to an SQS dead-letter queue instead of blocking the stream.
- If `sns.publish` fails, the pending offer record is deleted before the error is raised,
  otherwise the retry would be treated as a duplicate and the customer would never be notified.

## Consequences
- Delivery is effectively once per flag, at the cost of one extra write per offer.
- A crash between the counter increment and the publish can undercount the cap by one.
  Acceptable for marketing messages; not acceptable for payments.
- The suppressed offers remain queryable, so a real campaign could replay them later.
