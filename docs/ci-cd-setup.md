# CI/CD setup (one time, about 15 minutes)

GitHub Actions deploys this project with **no stored AWS keys**. GitHub proves its identity to
AWS with a short-lived OIDC token; the roles below only accept tokens from
`bigcatego/geo-campaign`, and the deploy role only from a specific GitHub *environment*.

```
pull request  -> read-only "plan" role  -> change set preview posted as a PR comment
merge to main -> "deploy dev" role      -> CloudFormation service role -> stack geo-campaign-dev
manual + approval -> "deploy prod" role -> CloudFormation service role -> stack geo-campaign-prod
```

## 1. Create the roles (needs admin credentials, once)

```bash
make bootstrap-cicd ENV=dev
```

If the account already has a `token.actions.githubusercontent.com` OIDC provider (IAM allows
only one), add `BOOTSTRAP_PARAMS="CreateOidcProvider=false"`. The command ends by printing four
values: `DeployRoleArn`, `CfnServiceRoleArn`, `ArtifactBucketName`, `PlanRoleArn`.

## 2. Create the GitHub environments

Repository > Settings > Environments:
- **dev**: no protection rules.
- **prod** (only if you will use it): tick *Required reviewers* and add yourself; under
  *Deployment branches* choose `main` only.

## 3. Set the GitHub variables and secrets

Role ARNs and the bucket name are not sensitive, so they are *variables*. The parameter strings
contain email addresses, so they are **secrets**: if this repository is public, its Actions logs
are public, and GitHub does not mask variables.
With the GitHub CLI (or Settings > Secrets and variables > Actions > Variables):

```bash
REPO=bigcatego/geo-campaign
gh variable set PLAN_ROLE_ARN       --repo $REPO --body "<PlanRoleArn>"
gh variable set ARTIFACT_BUCKET     --repo $REPO --body "<ArtifactBucketName>"
gh secret set PREVIEW_PARAMETERS    --repo $REPO --body "NotificationEmail=you@example.com AlertEmail=you@example.com"

gh variable set AWS_ROLE_ARN        --repo $REPO --env dev --body "<DeployRoleArn>"
gh variable set CFN_ROLE_ARN        --repo $REPO --env dev --body "<CfnServiceRoleArn>"
gh secret set EXTRA_PARAMETERS      --repo $REPO --env dev --body "NotificationEmail=you@example.com AlertEmail=you@example.com"
```

**Important:** `EXTRA_PARAMETERS` and `PREVIEW_PARAMETERS` must list the same parameters you used
when you deployed from your laptop (for example `MonthlyBudgetUsd=10`). A deploy resets every
parameter that is not passed, so a mismatch would, for instance, remove your email subscriptions.

In the web UI these two go under Settings > Secrets and variables > Actions > **Secrets** (and
**Environment secrets** for `dev`), not under Variables.

## 4. Protect `main` (recommended)

Also, in the `dev` environment settings, set *Deployment branches* to `main` only.


Settings > Branches > add a rule for `main`: require a pull request, and require the
`validate` checks to pass.

## 5. Try it

1. Open a pull request. Within a couple of minutes it gets an **Infrastructure preview** comment
   listing what would change (nothing is deployed).
2. Merge it. The **Deploy** workflow validates, deploys `dev`, uploads the Glue script and runs the
   smoke tests. A failed smoke test fails the run.
3. For prod: bootstrap it with
   `make bootstrap-cicd ENV=prod BOOTSTRAP_PARAMS="CreateSharedResources=false"`, set the three
   environment variables on the **prod** environment, then Actions > Deploy > Run workflow > prod.
   The run waits for your approval. Note that a prod stack has its own running costs.

## Troubleshooting

| Symptom | Cause |
|---|---|
| `Not authorized to perform sts:AssumeRoleWithWebIdentity` | The token's subject does not match the role. The deploy job must run in the `dev`/`prod` environment, the repo must be exactly `bigcatego/geo-campaign`, and pull requests from forks never get a token by design. |
| Deploy fails with `... is not authorized to perform: <service>:<Action>` in the stack events | The CloudFormation service role is missing a permission. Add it to `CfnServiceRole` in `bootstrap/github-oidc.yaml`, rerun `make bootstrap-cicd`, and rerun the job. |
| `Missing GitHub variable ...` | Step 3 was skipped or set on the wrong environment. |
| Preview job is skipped | `PLAN_ROLE_ARN` or `ARTIFACT_BUCKET` is not set as a repository variable. |

## Removing it

Delete the stack `geo-campaign-cicd-dev` (empty its artifact bucket first). The IAM roles and
OIDC provider go with it.
