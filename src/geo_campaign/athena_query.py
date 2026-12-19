"""Run one Athena query and print the result as a table (used by `make batch-results`).

Usage:
    python -m geo_campaign.athena_query --workgroup geo-campaign-dev \
        --database geo_campaign_dev "SELECT * FROM daily_quality"
"""

from __future__ import annotations

import argparse
import time


def run_query(client, sql, *, workgroup, database, timeout_s=120, poll_s=1.0, sleep=time.sleep):
    """Start a query, wait for it, return all rows (header first) as lists of strings."""
    qid = client.start_query_execution(
        QueryString=sql,
        WorkGroup=workgroup,
        QueryExecutionContext={"Database": database},
    )["QueryExecutionId"]

    waited = 0.0
    while True:
        status = client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        state = status["State"]
        if state == "SUCCEEDED":
            break
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(
                f"query {state}: {status.get('StateChangeReason', 'no reason given')}"
            )
        if waited >= timeout_s:
            raise TimeoutError(f"query {qid} still {state} after {timeout_s}s")
        sleep(poll_s)
        waited += poll_s

    rows: list[list[str]] = []
    for page in client.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
        for row in page["ResultSet"]["Rows"]:
            rows.append([cell.get("VarCharValue", "") for cell in row["Data"]])
    return rows


def format_table(rows: list[list[str]]) -> str:
    if not rows:
        return "(no rows)"
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    lines = ["  ".join(cell.ljust(w) for cell, w in zip(r, widths, strict=True)) for r in rows]
    lines.insert(1, "  ".join("-" * w for w in widths))
    if len(rows) == 1:
        lines.append("(no rows)")
    return "\n".join(lines)


def main() -> None:
    import boto3

    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("sql")
    p.add_argument("--workgroup", required=True)
    p.add_argument("--database", required=True)
    p.add_argument("--region", default="us-east-1")
    args = p.parse_args()
    client = boto3.client("athena", region_name=args.region)
    rows = run_query(client, args.sql, workgroup=args.workgroup, database=args.database)
    print(format_table(rows))


if __name__ == "__main__":
    main()
