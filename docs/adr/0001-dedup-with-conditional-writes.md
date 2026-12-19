# ADR 0001: Campaign deduplication with DynamoDB conditional writes

Status: accepted

## Context
A customer sitting near a store generates many tower events. We must send at most
one offer per customer per store per 24 hours, even if the streaming job retries
a micro-batch (Spark gives at-least-once delivery to custom sinks).

## Decision
One item per `customer_id#store_id` (`pk`). The Glue job writes with
`attribute_not_exists(pk) OR expires_at < :now`. A rejected write means "already
offered", so no stream record is produced and no second offer is sent. The
Lambda that sends the offer is triggered only by the table's stream.

## Consequences
- Dedup and trigger are one mechanism: the database decides, the stream reacts.
- DynamoDB TTL deletes lazily (often up to ~48h after expiry), so the condition
  must check `expires_at` explicitly rather than rely on the item being gone.
- TTL deletions appear in the stream as `REMOVE` events; the Lambda event source
  filters to `INSERT`/`MODIFY` only.
- The Lambda handler is still made idempotent (offer id = item key + window)
  because stream delivery is also at-least-once.

## Alternatives considered
- Stateful dedup inside Spark: adds checkpoint state and loses protection across job restarts.
- Redis/ElastiCache: extra always-on cost for a problem DynamoDB already solves.
