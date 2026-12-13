# Stage 7 step 8b.1 (S7-F3): the account-wide, always-on root. Applied once, before any environment, and never
# destroyed with one:
#   - the budget (alerts at $10 / $25 / $50, forecast + hard cap at $60, the cap action and the stop Lambda);
#   - the GitHub OIDC roles CI (plan, read-only) and cloud-env.yml (create / destroy cloud-test) use, so the
#     repository stores no AWS key.
# scripts/cloud/create.sh refuses to create cloud-test while this root's budget is missing.
locals {
  env  = "account"
  name = "eventpulse"
}

module "tags" {
  source = "../../modules/tags"
  env    = local.env
  owner  = var.owner
}

module "budget" {
  source                        = "../../modules/budget"
  name                          = local.name
  tags                          = module.tags.tags
  emails                        = var.alert_emails
  alert_thresholds_usd          = var.alert_thresholds_usd
  cap_usd                       = var.cap_usd
  deny_role_names               = var.github_repository != null ? [aws_iam_role.github_deploy[0].name] : []
  deny_user_names               = var.deny_user_names
  activate_cost_allocation_tags = var.activate_cost_allocation_tags
  dry_run                       = var.cap_dry_run
}
