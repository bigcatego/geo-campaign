# ADR 0006: CI/CD with GitHub OIDC and a CloudFormation service role

Status: accepted

## Decisions
- **No long-lived AWS keys.** GitHub Actions assumes a role with a short-lived OIDC token.
  A stolen repository setting or log then yields nothing reusable.
- **Trust is exact, not wildcarded.** Roles trust `repo:bigcatego/geo-campaign` with
  `StringEquals` on the subject: pull requests for the preview role, and
  `environment:<name>` for the deploy roles. A job outside the environment cannot deploy, and
  environments are where prod approval is enforced.
- **Two-hop deploys.** The GitHub deploy role may only run CloudFormation, upload artifacts, and
  pass *one* role (the CloudFormation service role) to CloudFormation. The service role holds the
  resource permissions, scoped by name to `geo-campaign-<env>-*`. GitHub itself can never create a
  resource, so a compromised workflow cannot, say, make an admin user.
- **Read-only preview on pull requests.** A separate role creates a change set, which is rendered
  as a PR comment and then deleted. It cannot execute anything. Forks are excluded entirely.
- **Prod is a promotion by hand.** Dev deploys on merge; prod only via a manual run that waits
  for an environment reviewer. A prod stack has real running costs, so it is opt-in.
- **Smoke tests gate the deploy.** After deploying, read-only checks confirm the stack, stream,
  state machine, watchdog and alarms are healthy.
- **Guardrails as tests.** Tests read the bootstrap template and workflows and fail if trust
  widens, static keys appear, an action is unpinned, or prod becomes automatic.

## Known limits (honest list)
- The repository is public, so Actions logs are public and variables are not masked. Parameter
  strings (they hold email addresses) are therefore secrets, and email values are explicitly masked
  before any step can print them. Role ARNs (which contain the AWS account id) remain variables.
- KMS management actions are scoped to `key/*` in the account, not to one key: key ids do not
  exist until creation, and aliases race with dependent resources. The service role could manage
  other keys in the account.
- Budgets are account-wide, and the service role's per-service permissions are action wildcards
  limited by resource name, not an exhaustive minimal action list.
- The bootstrap needs admin credentials once; after that nothing needs them.
- The service-role permissions were derived from the template, not generated from a successful
  run, so expect to add an action or two on the first deploy (the stack events name them).
