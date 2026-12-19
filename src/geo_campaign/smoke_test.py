"""Post-deploy smoke test: read-only checks that a freshly deployed stack is healthy.

Usage:
    python -m geo_campaign.smoke_test --stack geo-campaign-dev --region us-east-1
Exits non-zero if any check fails, which fails the deploy job.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass

HEALTHY_STACK_STATES = {"CREATE_COMPLETE", "UPDATE_COMPLETE"}


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


def stack_outputs(stack: dict) -> dict[str, str]:
    return {o["OutputKey"]: o["OutputValue"] for o in stack.get("Outputs", [])}


def run_checks(cfn, kinesis, lam, cloudwatch, sfn, stack_name: str) -> list[Check]:
    checks: list[Check] = []

    stack = cfn.describe_stacks(StackName=stack_name)["Stacks"][0]
    status = stack["StackStatus"]
    checks.append(Check("stack status", status in HEALTHY_STACK_STATES, status))
    outputs = stack_outputs(stack)

    summary = kinesis.describe_stream_summary(StreamName=outputs["EventStreamName"])
    stream_status = summary["StreamDescriptionSummary"]["StreamStatus"]
    checks.append(Check("kinesis stream", stream_status == "ACTIVE", stream_status))

    machine = sfn.describe_state_machine(stateMachineArn=outputs["BatchStateMachineArn"])
    checks.append(
        Check("daily batch state machine", machine["status"] == "ACTIVE", machine["status"])
    )

    response = lam.invoke(
        FunctionName=outputs["WatchdogFunctionName"], InvocationType="RequestResponse"
    )
    payload = json.loads(response["Payload"].read() or b"{}")
    watchdog_ok = (
        response["StatusCode"] == 200 and "FunctionError" not in response and "stopped" in payload
    )
    checks.append(Check("glue watchdog invokes cleanly", watchdog_ok, json.dumps(payload)))

    alarms = cloudwatch.describe_alarms(
        AlarmNamePrefix=f"{stack_name}-", AlarmTypes=["MetricAlarm"]
    )
    firing = [a["AlarmName"] for a in alarms["MetricAlarms"] if a["StateValue"] == "ALARM"]
    checks.append(
        Check(
            "no alarms firing",
            not firing,
            ", ".join(firing) or f"{len(alarms['MetricAlarms'])} alarms checked",
        )
    )
    return checks


def main() -> None:
    import boto3

    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--stack", required=True)
    p.add_argument("--region", default="us-east-1")
    args = p.parse_args()

    def client(name):
        return boto3.client(name, region_name=args.region)

    checks = run_checks(
        client("cloudformation"),
        client("kinesis"),
        client("lambda"),
        client("cloudwatch"),
        client("stepfunctions"),
        args.stack,
    )
    for c in checks:
        print(f"{'PASS' if c.ok else 'FAIL'}  {c.name}: {c.detail}")
    if not all(c.ok for c in checks):
        sys.exit(1)


if __name__ == "__main__":
    main()
