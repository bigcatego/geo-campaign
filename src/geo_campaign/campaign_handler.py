"""Campaign Lambda: DynamoDB stream of flagged customers -> offer record -> SNS.

Triggered by the flagged-customers table stream (INSERT/MODIFY only; TTL deletions arrive
as REMOVE and are filtered out). For each flag it:
  1. records the offer with a conditional write keyed by the triggering event, so a
     redelivered stream record can never produce a second offer (idempotency)
  2. takes a slot from an hourly counter; over the cap the offer is kept but marked
     SUPPRESSED_CAP and nothing is published (protects inboxes and the SNS bill)
  3. publishes to SNS and marks the offer SENT; if publishing fails the record is removed
     and the stream record is reported as failed, so the retry starts clean

Failures are reported per record (ReportBatchItemFailures); persistent failures end up in
the SQS dead-letter queue.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections import Counter
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from geo_campaign.reference_data import STORES

logger = logging.getLogger()
logger.setLevel(logging.INFO)

STORE_NAMES = {store_id: name for store_id, name, _lat, _lon in STORES}
HANDLED_EVENTS = {"INSERT", "MODIFY"}
OFFER_TTL_SECONDS = 30 * 24 * 3600
RATE_KEY_TTL_SECONDS = 2 * 3600


def _iso(ts: int) -> str:
    return (
        datetime.fromtimestamp(ts, timezone.utc)
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z")
    )


def _conditional_failure(exc: ClientError) -> bool:
    return exc.response["Error"]["Code"] == "ConditionalCheckFailedException"


def flag_from_record(record: dict) -> dict:
    """Flatten a DynamoDB stream image ({'S': 'x'}) into plain values."""
    image = record["dynamodb"]["NewImage"]
    return {key: next(iter(value.values())) for key, value in image.items()}


def build_message(flag: dict) -> str:
    store = STORE_NAMES.get(flag["store_id"], flag["store_id"])
    return f"You're near {store}. Show this message in store today for 10% off."


def take_hourly_slot(ddb, table: str, max_per_hour: int, now_s: int) -> bool:
    """Atomically count one notification in the current hour; False once the cap is hit."""
    hour = datetime.fromtimestamp(now_s, timezone.utc).strftime("%Y-%m-%dT%H")
    try:
        ddb.update_item(
            TableName=table,
            Key={"offer_id": {"S": f"RATE#{hour}"}},
            UpdateExpression="ADD #c :one SET #exp = :exp",
            ConditionExpression="attribute_not_exists(#c) OR #c < :cap",
            ExpressionAttributeNames={"#c": "sent_count", "#exp": "expires_at"},
            ExpressionAttributeValues={
                ":one": {"N": "1"},
                ":cap": {"N": str(max_per_hour)},
                ":exp": {"N": str(now_s + RATE_KEY_TTL_SECONDS)},
            },
        )
        return True
    except ClientError as exc:
        if _conditional_failure(exc):
            return False
        raise


def _set_status(ddb, table: str, offer_id: str, status: str, now_s: int) -> None:
    ddb.update_item(
        TableName=table,
        Key={"offer_id": {"S": offer_id}},
        UpdateExpression="SET #s = :s, updated_at = :t",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":s": {"S": status}, ":t": {"S": _iso(now_s)}},
    )


def process_flag(flag, *, ddb, sns, table, topic_arn, max_per_hour, now_s) -> str:
    """Returns 'sent', 'duplicate' or 'suppressed_cap'."""
    offer_id = f"{flag['customer_id']}#{flag['store_id']}#{flag['event_id']}"
    message = build_message(flag)
    try:
        ddb.put_item(
            TableName=table,
            Item={
                "offer_id": {"S": offer_id},
                "customer_id": {"S": flag["customer_id"]},
                "store_id": {"S": flag["store_id"]},
                "event_id": {"S": flag["event_id"]},
                "message": {"S": message},
                "status": {"S": "PENDING"},
                "created_at": {"S": _iso(now_s)},
                "expires_at": {"N": str(now_s + OFFER_TTL_SECONDS)},
            },
            ConditionExpression="attribute_not_exists(offer_id)",
        )
    except ClientError as exc:
        if _conditional_failure(exc):
            return "duplicate"
        raise

    if not take_hourly_slot(ddb, table, max_per_hour, now_s):
        _set_status(ddb, table, offer_id, "SUPPRESSED_CAP", now_s)
        return "suppressed_cap"

    try:
        sns.publish(
            TopicArn=topic_arn,
            Subject=f"Offer near {STORE_NAMES.get(flag['store_id'], flag['store_id'])}"[:100],
            Message=message,
            MessageAttributes={
                "store_id": {"DataType": "String", "StringValue": flag["store_id"]},
            },
        )
    except Exception:
        # Remove the pending record so the retry is not mistaken for a duplicate.
        ddb.delete_item(TableName=table, Key={"offer_id": {"S": offer_id}})
        raise
    _set_status(ddb, table, offer_id, "SENT", now_s)
    return "sent"


def process_event(event, *, ddb, sns, table, topic_arn, max_per_hour, now_s=None) -> dict:
    now_s = int(time.time() if now_s is None else now_s)
    counts: Counter = Counter()
    failures = []
    for record in event.get("Records", []):
        if record.get("eventName") not in HANDLED_EVENTS:
            counts["ignored"] += 1
            continue
        try:
            outcome = process_flag(
                flag_from_record(record),
                ddb=ddb,
                sns=sns,
                table=table,
                topic_arn=topic_arn,
                max_per_hour=max_per_hour,
                now_s=now_s,
            )
            counts[outcome] += 1
        except Exception:
            logger.exception("failed to process record")
            counts["failed"] += 1
            failures.append({"itemIdentifier": record["dynamodb"]["SequenceNumber"]})
    logger.info(json.dumps({"summary": dict(counts)}))
    return {"batchItemFailures": failures}


def handler(event, context):
    return process_event(
        event,
        ddb=boto3.client("dynamodb"),
        sns=boto3.client("sns"),
        table=os.environ["OFFERS_TABLE"],
        topic_arn=os.environ["TOPIC_ARN"],
        max_per_hour=int(os.environ.get("MAX_NOTIFICATIONS_PER_HOUR", "20")),
    )
