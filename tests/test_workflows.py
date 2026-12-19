"""Guardrails on the GitHub Actions workflows: no static keys, scoped OIDC, prod stays manual."""

import re
from pathlib import Path

import yaml

WORKFLOWS = Path(__file__).resolve().parents[1] / ".github" / "workflows"


def load(name):
    wf = yaml.safe_load((WORKFLOWS / name).read_text())
    wf["triggers"] = wf.get("on", wf.get(True))  # YAML 1.1 reads a bare `on` as True
    return wf


def all_files():
    return sorted(WORKFLOWS.glob("*.yml"))


def test_no_static_aws_credentials_anywhere():
    for path in all_files():
        text = path.read_text()
        for bad in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "secrets.AWS"):
            assert bad not in text, f"{path.name} mentions {bad}"


def test_every_action_is_pinned_to_a_version():
    for path in all_files():
        for line in path.read_text().splitlines():
            m = re.match(r"\s*-?\s*uses:\s*(\S+)", line)
            if not m or m.group(1).startswith("./"):
                continue
            ref = m.group(1)
            if ref.startswith("docker://"):
                assert not ref.endswith(":latest") and ":" in ref[len("docker://") :], ref
            else:
                assert "@" in ref, f"{path.name}: unpinned {ref}"


def test_ci_workflow_cannot_get_aws_credentials():
    ci = load("ci.yml")
    assert "id-token" not in str(ci.get("permissions", {}))
    assert "workflow_call" in ci["triggers"]


def test_deploy_job_runs_in_an_environment_and_uses_the_service_role():
    deploy = load("_deploy.yml")["jobs"]["deploy"]
    assert deploy["environment"] == "${{ inputs.environment }}"
    assert deploy["concurrency"]["cancel-in-progress"] is False
    text = (WORKFLOWS / "_deploy.yml").read_text()
    assert '--role-arn "$CFN_ROLE_ARN"' in text
    assert "smoke_test" in text


def test_prod_is_manual_only():
    jobs = load("deploy.yml")["jobs"]
    cond = jobs["deploy-prod"]["if"]
    assert "workflow_dispatch" in cond and "'prod'" in cond
    assert "push" not in cond
    assert jobs["deploy-prod"]["with"]["environment"] == "prod"
    assert jobs["deploy-dev"]["with"]["environment"] == "dev"


def test_deploys_wait_for_validation():
    jobs = load("deploy.yml")["jobs"]
    for name in ("deploy-dev", "deploy-prod"):
        assert "validate" in jobs[name]["needs"]


def test_pr_preview_is_read_only_and_skips_forks():
    wf = load("pr-preview.yml")
    job = wf["jobs"]["changeset"]
    assert "head.repo.full_name == github.repository" in job["if"]
    assert "dependabot[bot]" in job["if"]
    assert "environment" not in job  # preview must not use the deploy environments/roles
    text = (WORKFLOWS / "pr-preview.yml").read_text()
    assert "PLAN_ROLE_ARN" in text and "AWS_ROLE_ARN" not in text
    assert "--no-execute-changeset" in text
    assert "delete-change-set" in text


def test_parameter_strings_are_secrets_and_masked_because_the_repo_is_public():
    for name, secret in (
        ("_deploy.yml", "EXTRA_PARAMETERS"),
        ("pr-preview.yml", "PREVIEW_PARAMETERS"),
    ):
        text = (WORKFLOWS / name).read_text()
        assert f"secrets.{secret}" in text, name
        assert f"vars.{secret}" not in text, name
        assert "::add-mask::" in text, name
        # the masking step must run before anything else can print the values
        assert text.index("::add-mask::") < text.index("actions/checkout"), name


def test_deploy_refuses_to_silently_drop_deployed_settings():
    text = (WORKFLOWS / "_deploy.yml").read_text()
    assert text.index("Refuse to drop settings") < text.index("Deploy stack")
    assert "NotificationEmail" in text
