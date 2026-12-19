"""Cost guard: stop Glue streaming runs that have been running too long.

A streaming job bills per second until stopped, and a forgotten run is the one realistic way
this project can generate a surprise bill. A scheduled Lambda calls this every 15 minutes.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

ACTIVE_STATES = {"STARTING", "RUNNING", "WAITING"}


def find_runs_to_stop(runs: list[dict], now: datetime, max_hours: float) -> list[dict]:
    limit = timedelta(hours=max_hours)
    return [
        r for r in runs if r.get("JobRunState") in ACTIVE_STATES and now - r["StartedOn"] > limit
    ]


def run(glue, sns, *, job_name, topic_arn, max_hours, now=None) -> dict:
    now = now or datetime.now(timezone.utc)
    runs = glue.get_job_runs(JobName=job_name, MaxResults=20)["JobRuns"]
    overdue = find_runs_to_stop(runs, now, max_hours)
    if not overdue:
        return {"stopped": []}

    ids = [r["Id"] for r in overdue]
    glue.batch_stop_job_run(JobName=job_name, JobRunIds=ids)  # stop first, tell people second
    lines = [
        f"- {r['Id']} (running for {(now - r['StartedOn']).total_seconds() / 3600:.1f} hours)"
        for r in overdue
    ]
    sns.publish(
        TopicArn=topic_arn,
        Subject="Glue streaming job auto-stopped",
        Message=(
            f"Glue job {job_name} exceeded the {max_hours:g} hour limit and was stopped:\n"
            + "\n".join(lines)
            + "\nStart it again with: make glue-start"
        ),
    )
    return {"stopped": ids}


def handler(event, context):
    import boto3

    return run(
        boto3.client("glue"),
        boto3.client("sns"),
        job_name=os.environ["JOB_NAME"],
        topic_arn=os.environ["TOPIC_ARN"],
        max_hours=float(os.environ["MAX_HOURS"]),
    )
