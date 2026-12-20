"""Guardrails on bootstrap/github-oidc.yaml: who can assume the roles, and what they can do."""

from pathlib import Path

import pytest

from cfn_yaml import load_template

TEMPLATE = Path(__file__).resolve().parents[1] / "bootstrap" / "github-oidc.yaml"
PREFIX = "${ProjectName}-${Environment}-"


@pytest.fixture(scope="module")
def tpl():
    return load_template(TEMPLATE)


def statements(role):
    for policy in role["Properties"]["Policies"]:
        yield from policy["PolicyDocument"]["Statement"]


def as_list(value):
    return value if isinstance(value, list) else [value]


def trust(role):
    return role["Properties"]["AssumeRolePolicyDocument"]["Statement"][0]


# ------------------------------------------------------------------------ who can assume
@pytest.mark.parametrize(
    ("role_name", "sub_suffix"),
    [("PlanRole", ":pull_request"), ("DeployRole", ":environment:${Environment}")],
)
def test_github_roles_trust_only_this_repo_and_scope(tpl, role_name, sub_suffix):
    t = trust(tpl["Resources"][role_name])
    cond = t["Condition"]["StringEquals"]  # exact match, never StringLike
    assert cond["token.actions.githubusercontent.com:aud"] == "sts.amazonaws.com"
    sub = cond["token.actions.githubusercontent.com:sub"]["Fn::Sub"]
    assert sub == "repo:${GitHubRepo}" + sub_suffix
    assert "*" not in sub
    assert t["Action"] == "sts:AssumeRoleWithWebIdentity"


def test_repo_parameter_cannot_contain_wildcards(tpl):
    pattern = tpl["Parameters"]["GitHubRepo"]["AllowedPattern"]
    assert "*" not in pattern.replace("[A-Za-z0-9_.-]+", "")


def test_service_role_is_only_assumable_by_cloudformation_in_this_account(tpl):
    t = trust(tpl["Resources"]["CfnServiceRole"])
    assert t["Principal"] == {"Service": "cloudformation.amazonaws.com"}
    assert "aws:SourceAccount" in t["Condition"]["StringEquals"]


# --------------------------------------------------------------------------- what they can do
def test_deploy_role_cannot_create_resources_directly(tpl):
    allowed_services = {
        "cloudformation",
        "iam",
        "s3",
        "kms",
        "kinesis",
        "states",
        "lambda",
        "cloudwatch",
    }
    for s in statements(tpl["Resources"]["DeployRole"]):
        for action in as_list(s["Action"]):
            assert action.split(":")[0] in allowed_services, action
            assert not action.endswith(":*"), action
    lam = [
        a
        for s in statements(tpl["Resources"]["DeployRole"])
        for a in as_list(s["Action"])
        if a.startswith("lambda:")
    ]
    assert lam == ["lambda:InvokeFunction"]


def test_deploy_role_can_only_pass_the_cloudformation_service_role(tpl):
    passes = [
        s
        for s in statements(tpl["Resources"]["DeployRole"])
        if "iam:PassRole" in as_list(s["Action"])
    ]
    assert len(passes) == 1
    assert passes[0]["Resource"] == {"Fn::GetAtt": "CfnServiceRole.Arn"}
    assert (
        passes[0]["Condition"]["StringEquals"]["iam:PassedToService"]
        == "cloudformation.amazonaws.com"
    )


def test_plan_role_cannot_execute_or_modify_anything_but_previews(tpl):
    actions = {a for s in statements(tpl["Resources"]["PlanRole"]) for a in as_list(s["Action"])}
    assert "cloudformation:ExecuteChangeSet" not in actions
    assert not any(a.startswith(("iam:", "kms:", "lambda:", "glue:")) for a in actions)
    puts = [
        s
        for s in statements(tpl["Resources"]["PlanRole"])
        if "s3:PutObject" in as_list(s["Action"])
    ]
    assert all(p["Resource"]["Fn::Sub"].endswith("/pr/*") for p in puts)


ALLOWED_WILDCARD_RESOURCE = {
    "kms:CreateKey",
    "cloudwatch:DescribeAlarms",
    "logs:CreateLogDelivery",
    "logs:GetLogDelivery",
    "logs:UpdateLogDelivery",
    "logs:DeleteLogDelivery",
    "logs:ListLogDeliveries",
    "logs:PutResourcePolicy",
    "logs:DescribeResourcePolicies",
    "logs:DescribeLogGroups",
    "lambda:CreateEventSourceMapping",
    "lambda:UpdateEventSourceMapping",
    "lambda:DeleteEventSourceMapping",
    "lambda:GetEventSourceMapping",
    "lambda:ListEventSourceMappings",
    "lambda:TagResource",
    "lambda:UntagResource",
}


def test_service_role_is_scoped_by_project_and_environment_name(tpl):
    role = tpl["Resources"]["CfnServiceRole"]
    for s in statements(role):
        actions = as_list(s["Action"])
        assert not any(a in ("*", "iam:*") for a in actions), s["Sid"]
        resources = as_list(s["Resource"])
        if "*" in resources:
            assert set(actions) <= ALLOWED_WILDCARD_RESOURCE, s["Sid"]


def test_service_role_iam_actions_are_limited_to_this_environments_roles(tpl):
    role = tpl["Resources"]["CfnServiceRole"]
    iam_statements = [
        s for s in statements(role) if any(a.startswith("iam:") for a in as_list(s["Action"]))
    ]
    assert iam_statements
    for s in iam_statements:
        for resource in as_list(s["Resource"]):
            assert resource["Fn::Sub"].endswith(":role/" + PREFIX + "*"), s["Sid"]
    actions = {a for s in iam_statements for a in as_list(s["Action"])}
    for forbidden in (
        "iam:CreateUser",
        "iam:CreatePolicy",
        "iam:CreateAccessKey",
        "iam:AttachUserPolicy",
        "iam:PutUserPolicy",
    ):
        assert forbidden not in actions


def test_managed_policy_attachment_is_restricted_to_an_allow_list(tpl):
    attach = next(
        s
        for s in statements(tpl["Resources"]["CfnServiceRole"])
        if s["Sid"] == "AttachOnlyApprovedManagedPolicies"
    )
    allowed = attach["Condition"]["ArnLike"]["iam:PolicyARN"]
    assert len(allowed) == 2 and not any(
        "Administrator" in str(a) or "PowerUser" in str(a) for a in allowed
    )


def test_artifact_bucket_is_private_and_tls_only(tpl):
    bucket = tpl["Resources"]["ArtifactBucket"]["Properties"]
    assert all(bucket["PublicAccessBlockConfiguration"].values())
    policy = tpl["Resources"]["ArtifactBucketPolicy"]["Properties"]["PolicyDocument"]["Statement"][
        0
    ]
    assert (
        policy["Effect"] == "Deny" and policy["Condition"]["Bool"]["aws:SecureTransport"] == "false"
    )


def test_service_role_can_expand_the_sam_transform(tpl):
    # With a service role, CloudFormation runs the AWS::Serverless transform as that role.
    stmt = next(
        s for s in statements(tpl["Resources"]["CfnServiceRole"]) if s["Sid"] == "UseSamTransform"
    )
    assert stmt["Action"] == "cloudformation:CreateChangeSet"
    assert stmt["Resource"]["Fn::Sub"].endswith(":aws:transform/Serverless-2016-10-31")
