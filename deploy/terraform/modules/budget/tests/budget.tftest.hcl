# Stage 7 step 8b.3: the cost controls, with a mock AWS provider (nothing is created, no credentials needed).
mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  mock_resource "aws_sns_topic" {
    defaults = { arn = "arn:aws:sns:ap-south-1:123456789012:topic" }
  }
  mock_resource "aws_iam_policy" {
    defaults = { arn = "arn:aws:iam::123456789012:policy/eventpulse-budget-cap-deny-ec2" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/eventpulse-budget-action" }
  }
  mock_resource "aws_cloudwatch_log_group" {
    defaults = { arn = "arn:aws:logs:ap-south-1:123456789012:log-group:/aws/lambda/eventpulse-budget-cap-stop" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:ap-south-1:123456789012:function:eventpulse-budget-cap-stop" }
  }
}

variables {
  tags            = { project = "eventpulse", env = "account", owner = "test", managed_by = "terraform" }
  emails          = ["ops@example.com"]
  deny_role_names = ["eventpulse-terraform"]
}

run "alerts_at_10_25_50_and_the_cap" {
  command = apply

  assert {
    condition     = toset([for n in aws_budgets_budget.monthly.notification : n.threshold if n.notification_type == "ACTUAL"]) == toset([10, 25, 50, 60])
    error_message = "actual-spend alerts at exactly $10, $25, $50 (PRD) and at the cap"
  }
  assert {
    condition     = length([for n in aws_budgets_budget.monthly.notification : n if n.notification_type == "FORECASTED" && n.threshold == 60]) == 1
    error_message = "a forecast alert at the cap"
  }
  assert {
    condition     = alltrue([for n in aws_budgets_budget.monthly.notification : n.threshold_type == "ABSOLUTE_VALUE" && n.comparison_operator == "GREATER_THAN" && contains(n.subscriber_email_addresses, "ops@example.com")])
    error_message = "every notification is an absolute dollar amount and reaches the email"
  }
  assert {
    condition     = aws_budgets_budget.monthly.limit_amount == "60.00" && aws_budgets_budget.monthly.time_unit == "MONTHLY" && aws_budgets_budget.monthly.budget_type == "COST"
    error_message = "a monthly cost budget limited at the cap"
  }
  assert {
    condition     = one(aws_budgets_budget.monthly.cost_filter).name == "TagKeyValue" && one(aws_budgets_budget.monthly.cost_filter).values == tolist(["user:project$eventpulse"])
    error_message = "the budget counts only spend tagged project=eventpulse"
  }
}

run "cap_action_denies_new_instances_to_the_terraform_role" {
  command = apply

  assert {
    condition     = length(aws_budgets_budget_action.cap) == 1 && aws_budgets_budget_action.cap[0].approval_model == "AUTOMATIC" && aws_budgets_budget_action.cap[0].action_type == "APPLY_IAM_POLICY"
    error_message = "an automatic budget action applies an IAM policy"
  }
  assert {
    condition     = one(aws_budgets_budget_action.cap[0].action_threshold).action_threshold_value == 60
    error_message = "the action runs at the cap"
  }
  assert {
    condition     = one(one(aws_budgets_budget_action.cap[0].definition).iam_action_definition).roles == toset(["eventpulse-terraform"]) && one(one(aws_budgets_budget_action.cap[0].definition).iam_action_definition).policy_arn == aws_iam_policy.deny_new_instances.arn
    error_message = "the deny policy is attached to the Terraform role"
  }
  assert {
    condition     = jsondecode(aws_iam_policy.deny_new_instances.policy).Statement[0].Effect == "Deny" && toset(jsondecode(aws_iam_policy.deny_new_instances.policy).Statement[0].Action) == toset(["ec2:RunInstances", "ec2:StartInstances"])
    error_message = "the policy denies RunInstances and StartInstances"
  }
  assert {
    condition     = jsondecode(aws_iam_role_policy.budget_action[0].policy).Statement[0].Resource == ["arn:aws:iam::123456789012:role/eventpulse-terraform"] && jsondecode(aws_iam_role_policy.budget_action[0].policy).Statement[0].Condition.ArnEquals["iam:PolicyARN"] == aws_iam_policy.deny_new_instances.arn
    error_message = "the action's role may attach only the deny policy, only to the listed role"
  }
}

run "lambda_limited_to_tagged_resources" {
  command = apply

  assert {
    condition = alltrue([for s in data.aws_iam_policy_document.stop_tagged.statement :
      length(s.condition) == 1 && one(s.condition).variable == "aws:ResourceTag/project" && toset(one(s.condition).values) == toset(["eventpulse"])
    if anytrue([for a in s.actions : !startswith(a, "logs:") && !strcontains(a, ":Describe")])])
    error_message = "every changing action of the Lambda is limited to resources tagged project=eventpulse"
  }
  assert {
    condition = toset(flatten([for s in data.aws_iam_policy_document.stop_tagged.statement : s.actions])) == toset([
      "ec2:DescribeInstances", "autoscaling:DescribeAutoScalingGroups", "ec2:StopInstances", "autoscaling:UpdateAutoScalingGroup",
    "logs:CreateLogStream", "logs:PutLogEvents"])
    error_message = "the Lambda can stop and scale down, never terminate or delete"
  }
  assert {
    condition     = aws_sns_topic_subscription.stop_tagged.topic_arn == aws_sns_topic.cap.arn && aws_sns_topic_subscription.stop_tagged.protocol == "lambda"
    error_message = "the cap topic runs the Lambda"
  }
  assert {
    condition     = aws_lambda_function.stop_tagged.environment[0].variables == tomap({ TAG_KEY = "project", TAG_VALUE = "eventpulse", DRY_RUN = "false" })
    error_message = "the Lambda stops project=eventpulse"
  }
  assert {
    condition     = alltrue([for r in [aws_sns_topic.alerts, aws_sns_topic.cap, aws_lambda_function.stop_tagged, aws_iam_role.stop_tagged, aws_cloudwatch_log_group.stop_tagged, aws_iam_policy.deny_new_instances] : r.tags.project == "eventpulse" && r.tags.owner == "test"]) && aws_budgets_budget.monthly.tags.env == "account"
    error_message = "every resource of the module is tagged"
  }
}

run "no_principals_means_no_action_but_still_the_lambda" {
  command = apply
  variables {
    deny_role_names = []
  }
  assert {
    condition     = length(aws_budgets_budget_action.cap) == 0 && length(aws_iam_role.budget_action) == 0
    error_message = "no budget action without a principal to restrict"
  }
  assert {
    condition     = aws_sns_topic_subscription.stop_tagged.endpoint == aws_lambda_function.stop_tagged.arn
    error_message = "the stop Lambda still runs at the cap"
  }
}

run "alert_above_the_cap_is_refused" {
  command = plan
  variables {
    cap_usd = 40
  }
  expect_failures = [aws_budgets_budget.monthly]
}

run "alarm_without_a_recipient_is_refused" {
  command = plan
  variables {
    emails = []
  }
  expect_failures = [var.emails]
}
