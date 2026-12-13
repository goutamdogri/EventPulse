# account (Stage 7 step 8b.1)

The always-on root of the AWS account. Applied once, after [bootstrap](../../bootstrap/README.md) and before any
environment, and never destroyed with one. `make cloud-up` refuses to create an environment while its budget is
missing.

| What | Why |
| --- | --- |
| Monthly cost budget `eventpulse-monthly` (spend tagged `project=eventpulse`) | Alerts by email + SNS at **$10, $25, $50** actual (PRD), a forecast alert at the cap |
| Hard cap at **$60**: a Budgets action | Attaches a deny policy (`ec2:RunInstances`, `ec2:StartInstances`) to the GitHub deploy role (and `deny_user_names`) |
| Hard cap: the Lambda `eventpulse-budget-cap-stop` | Subscribed to the cap topic: sets every Auto Scaling group tagged `project=eventpulse` to 0 and stops every tagged instance. Never terminates, never deletes data |
| GitHub OIDC roles (when `github_repository` is set) | `eventpulse-github-plan` (read-only, CI's plan on pull requests) and `eventpulse-github-deploy` (cloud-env.yml and deploy.yml; only `main` and the `cloud-test` / `demo` GitHub environments). No AWS key in GitHub |

**AWS budgets lag by hours (up to a day).** The cap is a backstop. The primary controls are the session discipline:
`expires_at` on every burst environment, `make cloud-down` ending in a leak check, and the hourly auto-destroy.

## Apply

```bash
cd deploy/terraform/envs/account
cp backend.hcl.example backend.hcl                       # values: terraform -chdir=../../bootstrap output backend_hcl
cat > owner.auto.tfvars <<'TF'                            # gitignored: no address or handle in the repository
owner             = "<your handle>"
alert_emails      = ["<you>@<domain>"]
github_repository = "<owner>/<repo>"                     # omit for no GitHub roles
TF
terraform init -backend-config=backend.hcl
terraform apply
```

Then:

1. **Confirm the SNS subscription email** AWS sends to each address. The budget's own emails work without it.
2. **The day after the first environment ran**, set `activate_cost_allocation_tags = true` and apply again. AWS can
   activate `project`, `env` and `session` as cost allocation tags only after it has seen them on a resource. Until
   then the budget counts nothing and `make cloud-cost-report` reports $0.
3. **GitHub** (Settings, Secrets and variables, Actions, Variables):
   - `AWS_ROLE_ARN` = `terraform output -raw github_deploy_role_arn`;
   - `AWS_PLAN_ROLE_ARN` = `terraform output -raw github_plan_role_arn`;
   - `TF_STATE_BUCKET` = the bootstrap bucket;
   - optionally `AWS_REGION` and `OPERATOR_CIDRS`.

   Create the GitHub environments `cloud-test` and `demo` with required reviewers.
4. If the account already has the GitHub OIDC provider (another project), set `create_github_oidc_provider = false`.

## Rehearse the cap without spending $60

```bash
terraform apply -var cap_dry_run=true                   # the Lambda only logs what it would stop
aws sns publish --topic-arn "$(terraform output -raw cap_topic_arn)" --message 'rehearsal'
aws logs tail /aws/lambda/eventpulse-budget-cap-stop --since 5m   # {"event": "eventpulse-budget-cap", "dry_run": true, ...}
terraform apply                                         # back to stopping for real
```

## When the cap fired

Instances are stopped, the groups are at 0, and the deploy role cannot start instances. Find out what ran (Cost
Explorer by `session`), `make cloud-down` (destroy needs no new instance), then reverse the action:

```bash
aws budgets execute-budget-action --account-id "$(aws sts get-caller-identity --query Account --output text)" \
  --budget-name eventpulse-monthly --action-id "$(terraform output -raw cap_action_id)" --execution-type REVERSE_BUDGET_ACTION
```
