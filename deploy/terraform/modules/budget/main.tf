# Stage 7 step 8b.1 (S7-F3): the account's cost controls. Lives in envs/account (always on), so destroying an
# environment never removes its alarms.
#
#   spend (tag project=eventpulse)  ->  $10 / $25 / $50 actual        -> email + alerts topic
#                                   ->  cap forecast                   -> email + alerts topic
#                                   ->  cap actual                     -> email + cap topic -> Lambda: stop tagged
#                                                                         instances, zero tagged ASGs
#                                   ->  cap actual (budget action)     -> deny ec2:RunInstances/StartInstances to
#                                                                         the operator roles/users
#
# AWS Budgets data lags by hours (up to a day): the cap is a backstop. The primary control is the session
# discipline (create.sh sets expires_at, destroy.sh ends in a leak check, cloud-env.yml destroys late envs).
data "aws_caller_identity" "this" {}
data "aws_partition" "this" {}

locals {
  account   = data.aws_caller_identity.this.account_id
  partition = data.aws_partition.this.partition
  # Budgets tag filter syntax: user:<key>$<value> (format, because "$${" would escape the interpolation)
  tag_filter = format("user:%s$%s", var.cost_filter_tag.key, var.cost_filter_tag.value)
  # the budget action needs at least one principal; without one only the Lambda acts at the cap
  cap_action = length(var.deny_role_names) + length(var.deny_user_names) > 0
}

# ---- topics -------------------------------------------------------------------------------------------------------
# Budgets cannot publish to a topic encrypted with the AWS managed key (aws/sns), and the messages carry no secret
# (a budget name and an amount): the topics are unencrypted on purpose.
#trivy:ignore:AVD-AWS-0095 Budgets cannot publish to an aws/sns-encrypted topic; messages hold no secret
resource "aws_sns_topic" "alerts" {
  name = "${var.name}-budget-alerts"
  tags = var.tags
}

#trivy:ignore:AVD-AWS-0095 Budgets cannot publish to an aws/sns-encrypted topic; messages hold no secret
resource "aws_sns_topic" "cap" {
  name = "${var.name}-budget-cap"
  tags = var.tags
}

data "aws_iam_policy_document" "budgets_publish" {
  for_each = { alerts = aws_sns_topic.alerts.arn, cap = aws_sns_topic.cap.arn }
  statement {
    sid       = "BudgetsPublish"
    actions   = ["SNS:Publish"]
    resources = [each.value]
    principals {
      type        = "Service"
      identifiers = ["budgets.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
  }
}

resource "aws_sns_topic_policy" "budgets_publish" {
  for_each = { alerts = aws_sns_topic.alerts.arn, cap = aws_sns_topic.cap.arn }
  arn      = each.value
  policy   = data.aws_iam_policy_document.budgets_publish[each.key].json
}

# each address gets a confirmation email once; until it is confirmed, the topic does not reach it (the budget's
# own email subscribers below work without confirmation)
resource "aws_sns_topic_subscription" "email" {
  for_each  = toset(var.emails)
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = each.value
}

# ---- the budget ---------------------------------------------------------------------------------------------------
resource "aws_budgets_budget" "monthly" {
  name         = "${var.name}-monthly"
  budget_type  = "COST"
  limit_amount = format("%.2f", var.cap_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "TagKeyValue"
    values = [local.tag_filter]
  }

  dynamic "notification" {
    for_each = var.alert_thresholds_usd
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "ABSOLUTE_VALUE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = var.emails
      subscriber_sns_topic_arns  = [aws_sns_topic.alerts.arn]
    }
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = var.cap_usd
    threshold_type             = "ABSOLUTE_VALUE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = var.emails
    subscriber_sns_topic_arns  = [aws_sns_topic.alerts.arn]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = var.cap_usd
    threshold_type             = "ABSOLUTE_VALUE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = var.emails
    subscriber_sns_topic_arns  = [aws_sns_topic.cap.arn]
  }

  tags = var.tags

  depends_on = [aws_sns_topic_policy.budgets_publish]

  lifecycle {
    precondition {
      condition     = alltrue([for t in var.alert_thresholds_usd : t < var.cap_usd])
      error_message = "every alert threshold must be below the cap."
    }
  }
}

# ---- the cap: deny new instances ----------------------------------------------------------------------------------
resource "aws_iam_policy" "deny_new_instances" {
  name        = "${var.name}-budget-cap-deny-ec2"
  description = "Attached by the ${var.name} budget action at the cap: no new or restarted EC2 instances. Reverse: aws budgets execute-budget-action --execution-type REVERSE_BUDGET_ACTION."
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "BudgetCapReached"
      Effect   = "Deny"
      Action   = ["ec2:RunInstances", "ec2:StartInstances"]
      Resource = "*"
    }]
  })
  tags = var.tags
}

data "aws_iam_policy_document" "budgets_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["budgets.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
  }
}

resource "aws_iam_role" "budget_action" {
  count              = local.cap_action ? 1 : 0
  name               = "${var.name}-budget-action"
  assume_role_policy = data.aws_iam_policy_document.budgets_assume.json
  tags               = var.tags
}

# the action may attach and detach exactly the deny policy, and only to the listed principals
resource "aws_iam_role_policy" "budget_action" {
  count = local.cap_action ? 1 : 0
  name  = "attach-deny-policy"
  role  = aws_iam_role.budget_action[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid    = "AttachDenyPolicyOnly"
      Effect = "Allow"
      Action = ["iam:AttachRolePolicy", "iam:DetachRolePolicy", "iam:AttachUserPolicy", "iam:DetachUserPolicy"]
      Resource = concat(
        [for r in var.deny_role_names : "arn:${local.partition}:iam::${local.account}:role/${r}"],
        [for u in var.deny_user_names : "arn:${local.partition}:iam::${local.account}:user/${u}"],
      )
      Condition = { ArnEquals = { "iam:PolicyARN" = aws_iam_policy.deny_new_instances.arn } }
    }]
  })
}

resource "aws_budgets_budget_action" "cap" {
  count              = local.cap_action ? 1 : 0
  budget_name        = aws_budgets_budget.monthly.name
  action_type        = "APPLY_IAM_POLICY"
  approval_model     = "AUTOMATIC"
  notification_type  = "ACTUAL"
  execution_role_arn = aws_iam_role.budget_action[0].arn

  action_threshold {
    action_threshold_type  = "ABSOLUTE_VALUE"
    action_threshold_value = var.cap_usd
  }

  definition {
    iam_action_definition {
      policy_arn = aws_iam_policy.deny_new_instances.arn
      roles      = length(var.deny_role_names) > 0 ? var.deny_role_names : null
      users      = length(var.deny_user_names) > 0 ? var.deny_user_names : null
    }
  }

  dynamic "subscriber" {
    for_each = var.emails
    content {
      address           = subscriber.value
      subscription_type = "EMAIL"
    }
  }

  tags = var.tags

  depends_on = [aws_iam_role_policy.budget_action]
}

# ---- the cap: stop what runs (Lambda) -----------------------------------------------------------------------------
data "archive_file" "stop_tagged" {
  type        = "zip"
  source_file = "${path.module}/lambda/stop_tagged.py"
  output_path = "${path.module}/.build/stop_tagged.zip"
}

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "stop_tagged" {
  name               = "${var.name}-budget-cap-stop"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
  tags               = var.tags
}

resource "aws_cloudwatch_log_group" "stop_tagged" {
  name              = "/aws/lambda/${var.name}-budget-cap-stop"
  retention_in_days = var.log_retention_days
  tags              = var.tags
}

# describe calls cannot be scoped by tag (AWS); every change is allowed only on resources carrying the tag
data "aws_iam_policy_document" "stop_tagged" {
  statement {
    sid       = "Describe"
    actions   = ["ec2:DescribeInstances", "autoscaling:DescribeAutoScalingGroups"]
    resources = ["*"]
  }
  statement {
    sid       = "StopTaggedInstancesOnly"
    actions   = ["ec2:StopInstances"]
    resources = ["arn:${local.partition}:ec2:*:${local.account}:instance/*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/${var.cost_filter_tag.key}"
      values   = [var.cost_filter_tag.value]
    }
  }
  statement {
    sid       = "ZeroTaggedGroupsOnly"
    actions   = ["autoscaling:UpdateAutoScalingGroup"]
    resources = ["arn:${local.partition}:autoscaling:*:${local.account}:autoScalingGroup:*:autoScalingGroupName/*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/${var.cost_filter_tag.key}"
      values   = [var.cost_filter_tag.value]
    }
  }
  statement {
    sid       = "OwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.stop_tagged.arn}:*"]
  }
}

resource "aws_iam_role_policy" "stop_tagged" {
  name   = "stop-tagged"
  role   = aws_iam_role.stop_tagged.id
  policy = data.aws_iam_policy_document.stop_tagged.json
}

#trivy:ignore:AVD-AWS-0066 X-Ray tracing for a function that runs at most once a month adds cost, not insight
resource "aws_lambda_function" "stop_tagged" {
  function_name    = "${var.name}-budget-cap-stop"
  description      = "Budget cap: stop instances and zero Auto Scaling groups tagged ${var.cost_filter_tag.key}=${var.cost_filter_tag.value}"
  role             = aws_iam_role.stop_tagged.arn
  runtime          = "python3.13"
  handler          = "stop_tagged.handler"
  filename         = data.archive_file.stop_tagged.output_path
  source_code_hash = data.archive_file.stop_tagged.output_base64sha256
  timeout          = 120
  memory_size      = 128

  environment {
    variables = {
      TAG_KEY   = var.cost_filter_tag.key
      TAG_VALUE = var.cost_filter_tag.value
      DRY_RUN   = tostring(var.dry_run)
    }
  }

  tags       = var.tags
  depends_on = [aws_cloudwatch_log_group.stop_tagged, aws_iam_role_policy.stop_tagged]
}

resource "aws_lambda_permission" "sns" {
  statement_id  = "AllowCapTopic"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.stop_tagged.function_name
  principal     = "sns.amazonaws.com"
  source_arn    = aws_sns_topic.cap.arn
}

resource "aws_sns_topic_subscription" "stop_tagged" {
  topic_arn = aws_sns_topic.cap.arn
  protocol  = "lambda"
  endpoint  = aws_lambda_function.stop_tagged.arn
}

# ---- cost allocation tags -----------------------------------------------------------------------------------------
# The budget filters on project; the cost report (scripts/cloud/cost-report.sh) groups by env and session. AWS can
# activate a tag only after it has seen it on a resource: enable on the second apply (README).
resource "aws_ce_cost_allocation_tag" "this" {
  for_each = var.activate_cost_allocation_tags ? toset([var.cost_filter_tag.key, "env", "session"]) : toset([])
  tag_key  = each.value
  status   = "Active"
}
