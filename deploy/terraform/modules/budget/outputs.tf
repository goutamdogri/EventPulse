output "budget_name" {
  value = aws_budgets_budget.monthly.name
}

output "alerts_topic_arn" {
  value = aws_sns_topic.alerts.arn
}

output "cap_topic_arn" {
  description = "Publishing a budget-like message here runs the stop Lambda (a rehearsal with dry_run = true)."
  value       = aws_sns_topic.cap.arn
}

output "stop_function_name" {
  value = aws_lambda_function.stop_tagged.function_name
}

output "deny_policy_arn" {
  value = aws_iam_policy.deny_new_instances.arn
}

output "cap_action_id" {
  description = "The budget action's id (null without deny principals): reverse it with aws budgets execute-budget-action."
  value       = local.cap_action ? aws_budgets_budget_action.cap[0].action_id : null
}

output "thresholds_usd" {
  value = { alerts = var.alert_thresholds_usd, cap = var.cap_usd }
}

output "cap_action_definition" {
  description = "The budget action's definition (tests: which principals lose new instances at the cap)."
  value       = local.cap_action ? aws_budgets_budget_action.cap[0].definition : null
}
