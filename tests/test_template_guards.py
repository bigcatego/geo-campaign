"""Policy-as-code checks on template.yaml: guardrails that must not regress."""

import json
import re
from pathlib import Path

import pytest

from cfn_yaml import load_template

TEMPLATE = Path(__file__).resolve().parents[1] / "template.yaml"


@pytest.fixture(scope="module")
def template():
    return load_template(TEMPLATE)


def resources_of(template, rtype):
    return {k: v for k, v in template["Resources"].items() if v["Type"] == rtype}


def policy_statements(node):
    """Identity-policy statements (no Principal) anywhere in the template."""
    if isinstance(node, dict):
        if "Effect" in node and "Action" in node and "Principal" not in node:
            yield node
        for value in node.values():
            yield from policy_statements(value)
    elif isinstance(node, list):
        for item in node:
            yield from policy_statements(item)


# --------------------------------------------------------------------------- guardrails
def test_every_alarm_notifies_the_alert_topic(template):
    alarms = resources_of(template, "AWS::CloudWatch::Alarm")
    assert len(alarms) >= 4
    for name, alarm in alarms.items():
        assert {"Ref": "BatchAlertTopic"} in alarm["Properties"]["AlarmActions"], name


def test_alert_topic_uses_the_cmk_not_the_aws_managed_key(template):
    # Alarms and EventBridge cannot publish to a topic encrypted with alias/aws/sns.
    key = template["Resources"]["BatchAlertTopic"]["Properties"]["KmsMasterKeyId"]
    assert key == {"Fn::GetAtt": "DataKey.Arn"}


def test_cmk_policy_allows_only_the_alert_publishing_services(template):
    statements = template["Resources"]["DataKey"]["Properties"]["KeyPolicy"]["Statement"]
    svc = next(s for s in statements if s["Sid"] == "AllowAlertPublishers")
    assert set(svc["Principal"]["Service"]) == {
        "cloudwatch.amazonaws.com",
        "events.amazonaws.com",
        "budgets.amazonaws.com",
    }
    assert "aws:SourceAccount" in svc["Condition"]["StringEquals"]


def test_cost_guards_are_in_place(template):
    params = template["Parameters"]
    assert params["BatchScheduleState"]["Default"] == "DISABLED"
    assert 0 < params["MaxStreamingHours"]["Default"] <= 12
    watchdog = template["Resources"]["GlueWatchdogFunction"]["Properties"]
    assert watchdog["Events"]["EveryFifteenMinutes"]["Properties"]["Schedule"] == "rate(15 minutes)"
    assert resources_of(template, "AWS::Budgets::Budget")


def test_watchdog_can_only_stop_the_streaming_job(template):
    statements = template["Resources"]["GlueWatchdogFunction"]["Properties"]["Policies"][0][
        "Statement"
    ]
    stop = next(s for s in statements if s["Sid"] == "StopOnlyTheStreamingJob")
    assert "Fn::Sub" in stop["Resource"] and "${StreamingJob}" in stop["Resource"]["Fn::Sub"]


ALLOWED_WILDCARD_RESOURCE_ACTIONS = {
    "cloudwatch:PutMetricData",  # no resource-level permissions
    "logs:CreateLogDelivery",  # Step Functions log delivery: no resource-level permissions
    "logs:GetLogDelivery",
    "logs:UpdateLogDelivery",
    "logs:DeleteLogDelivery",
    "logs:ListLogDeliveries",
    "logs:PutResourcePolicy",
    "logs:DescribeResourcePolicies",
    "logs:DescribeLogGroups",
}


def as_list(value):
    return value if isinstance(value, list) else [value]


def test_no_admin_actions_and_wildcard_resources_are_allow_listed(template):
    for statement in policy_statements(template["Resources"]):
        if statement["Effect"] != "Allow":
            continue
        actions = as_list(statement["Action"])
        assert "*" not in actions, statement
        assert not any(a.endswith(":*") for a in actions), statement
        if "*" in as_list(statement.get("Resource", [])):
            assert set(actions) <= ALLOWED_WILDCARD_RESOURCE_ACTIONS, statement


# ---------------------------------------------------------------------------- dashboard
def test_dashboard_body_is_valid_json_with_expected_widgets(template):
    dashboard = resources_of(template, "AWS::CloudWatch::Dashboard")["OpsDashboard"]
    body = dashboard["Properties"]["DashboardBody"]["Fn::Sub"]
    rendered = re.sub(r"\$\{[^}]+\}", "x", body)
    widgets = json.loads(rendered)["widgets"]
    titles = [w["properties"]["title"] for w in widgets]
    assert len(widgets) == 8
    for expected in ("consumer lag", "Quarantine rate", "Dead-letter", "Daily batch"):
        assert any(expected in t for t in titles), expected
