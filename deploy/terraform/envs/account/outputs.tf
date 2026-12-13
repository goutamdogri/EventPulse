output "budget_name" {
  description = "scripts/cloud/create.sh checks that this budget exists before it creates cloud-test."
  value       = module.budget.budget_name
}

output "thresholds_usd" {
  value = module.budget.thresholds_usd
}

output "cap_topic_arn" {
  description = "Rehearse the cap: set cap_dry_run = true, publish to this topic, read the Lambda's log."
  value       = module.budget.cap_topic_arn
}

output "stop_function_name" {
  value = module.budget.stop_function_name
}

output "cap_action_id" {
  value = module.budget.cap_action_id
}

output "github_plan_role_arn" {
  description = "Repository variable AWS_PLAN_ROLE_ARN (ci.yml: terraform plan on pull requests)."
  value       = local.github ? aws_iam_role.github_plan[0].arn : null
}

output "github_deploy_role_arn" {
  description = "Repository variable AWS_ROLE_ARN (cloud-env.yml: create, destroy, auto-destroy)."
  value       = local.github ? aws_iam_role.github_deploy[0].arn : null
}
