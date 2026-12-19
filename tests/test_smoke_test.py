import io
import json

from geo_campaign.smoke_test import run_checks, stack_outputs

OUTPUTS = [
    {"OutputKey": "EventStreamName", "OutputValue": "stream"},
    {"OutputKey": "BatchStateMachineArn", "OutputValue": "arn:sm"},
    {"OutputKey": "WatchdogFunctionName", "OutputValue": "watchdog"},
]


class Cfn:
    def __init__(self, status="UPDATE_COMPLETE"):
        self.status = status

    def describe_stacks(self, StackName):  # noqa: N803
        return {"Stacks": [{"StackStatus": self.status, "Outputs": OUTPUTS}]}


class Kinesis:
    def __init__(self, status="ACTIVE"):
        self.status = status

    def describe_stream_summary(self, StreamName):  # noqa: N803
        return {"StreamDescriptionSummary": {"StreamStatus": self.status}}


class Sfn:
    def __init__(self, status="ACTIVE"):
        self.status = status

    def describe_state_machine(self, stateMachineArn):  # noqa: N803
        return {"status": self.status}


class Lam:
    def __init__(self, payload=None, error=False):
        self.payload, self.error = payload if payload is not None else {"stopped": []}, error

    def invoke(self, **kwargs):
        resp = {"StatusCode": 200, "Payload": io.BytesIO(json.dumps(self.payload).encode())}
        if self.error:
            resp["FunctionError"] = "Unhandled"
        return resp


class Cw:
    def __init__(self, states=("OK", "INSUFFICIENT_DATA")):
        self.states = states

    def describe_alarms(self, **kwargs):
        return {
            "MetricAlarms": [
                {"AlarmName": f"a{i}", "StateValue": s} for i, s in enumerate(self.states)
            ]
        }


def run(**overrides):
    parts = {"cfn": Cfn(), "kinesis": Kinesis(), "lam": Lam(), "cloudwatch": Cw(), "sfn": Sfn()}
    parts.update(overrides)
    return {c.name: c for c in run_checks(stack_name="geo-campaign-dev", **parts)}


def test_healthy_stack_passes_everything():
    checks = run()
    assert len(checks) == 5 and all(c.ok for c in checks.values())


def test_stack_outputs_helper():
    assert stack_outputs({"Outputs": OUTPUTS})["EventStreamName"] == "stream"


def test_rolled_back_stack_fails():
    assert not run(cfn=Cfn("UPDATE_ROLLBACK_COMPLETE"))["stack status"].ok


def test_inactive_stream_fails():
    assert not run(kinesis=Kinesis("UPDATING"))["kinesis stream"].ok


def test_failing_watchdog_fails():
    assert not run(lam=Lam(error=True))["glue watchdog invokes cleanly"].ok
    assert not run(lam=Lam(payload={"unexpected": 1}))["glue watchdog invokes cleanly"].ok


def test_firing_alarm_fails_and_is_named():
    check = run(cloudwatch=Cw(("OK", "ALARM")))["no alarms firing"]
    assert not check.ok and "a1" in check.detail
