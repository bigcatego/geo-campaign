"""Empty the flagged-customers and offers tables so a demo produces fresh offers.

The 24-hour dedup window means customers flagged earlier today would not trigger a new offer.
This also clears the hourly notification counter, which lives in the offers table.
Dev only: the environment choices exclude prod on purpose.

Usage:
    python -m geo_campaign.demo_reset --env dev
"""

from __future__ import annotations

import argparse

TABLE_KEYS = {"flagged-customers": "pk", "offers": "offer_id"}
BATCH = 25  # BatchWriteItem limit


def reset_table(client, table: str, key_name: str, max_retries: int = 5) -> int:
    """Delete every item in a table (keys only are read). Returns how many were deleted."""
    deleted = 0
    kwargs = {
        "TableName": table,
        "ProjectionExpression": "#k",
        "ExpressionAttributeNames": {"#k": key_name},
    }
    while True:
        page = client.scan(**kwargs)
        keys = [{key_name: item[key_name]} for item in page.get("Items", [])]
        for i in range(0, len(keys), BATCH):
            pending = {table: [{"DeleteRequest": {"Key": k}} for k in keys[i : i + BATCH]]}
            for _ in range(max_retries):
                response = client.batch_write_item(RequestItems=pending)
                pending = response.get("UnprocessedItems") or {}
                if not pending:
                    break
            else:
                raise RuntimeError(f"could not delete all items from {table}")
            deleted += len(keys[i : i + BATCH])
        if "LastEvaluatedKey" not in page:
            return deleted
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def main() -> None:
    import boto3

    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--env", choices=["dev"], default="dev")  # never prod
    p.add_argument("--region", default="us-east-1")
    args = p.parse_args()
    client = boto3.client("dynamodb", region_name=args.region)
    for suffix, key in TABLE_KEYS.items():
        table = f"geo-campaign-{args.env}-{suffix}"
        print(f"{table}: deleted {reset_table(client, table, key)} item(s)")


if __name__ == "__main__":
    main()
