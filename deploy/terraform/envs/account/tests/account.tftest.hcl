# Stage 7 step 8b.3: the account root with a mock AWS provider.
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
    defaults = { arn = "arn:aws:iam::123456789012:role/mock" }
  }
  mock_resource "aws_iam_openid_connect_provider" {
    defaults = { arn = "arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com" }
  }
  mock_resource "aws_cloudwatch_log_group" {
    defaults = { arn = "arn:aws:logs:ap-south-1:123456789012:log-group:/aws/lambda/eventpulse-budget-cap-stop" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:ap-south-1:123456789012:function:eventpulse-budget-cap-stop" }
  }
}

variables {
  owner             = "test"
  alert_emails      = ["ops@example.com"]
  github_repository = "example/eventpulse"
}

run "committed_values_and_github_roles" {
  command = apply

  assert {
    condition     = tolist(output.thresholds_usd.alerts) == tolist([10, 25, 50]) && output.thresholds_usd.cap == 60
    error_message = "the PRD's alerts and the cap"
  }
  assert {
    condition     = one(one(module.budget.cap_action_definition).iam_action_definition).roles == toset(["eventpulse-github-deploy"])
    error_message = "the cap denies new instances to the deploy role"
  }
  assert {
    condition     = toset(one([for s in data.aws_iam_policy_document.github_trust["deploy"].statement : [for c in s.condition : c.values if c.test == "StringLike"]])[0]) == toset(["repo:example/eventpulse:ref:refs/heads/main", "repo:example/eventpulse:environment:cloud-test", "repo:example/eventpulse:environment:demo"])
    error_message = "only main and the cloud-test / demo environments may assume the deploy role (not pull requests)"
  }
  assert {
    condition     = aws_iam_role_policy_attachment.github_plan_read[0].policy_arn == "arn:aws:iam::aws:policy/ReadOnlyAccess"
    error_message = "the plan role is read-only"
  }
  assert {
    condition     = alltrue([for s in jsondecode(aws_iam_role_policy.github_deploy_iam[0].policy).Statement : s.Effect == "Deny" || s.Sid == "ServiceLinkedRoles" || alltrue([for r in s.Resource : strcontains(r, "/eventpulse-")])])
    error_message = "the deploy role's IAM rights are limited to eventpulse-* roles and instance profiles"
  }
  assert {
    condition     = module.tags.tags.env == "account" && !contains(keys(module.tags.tags), "expires_at")
    error_message = "the account root is always on: tagged, never expiring"
  }
}

run "without_github_no_roles_and_no_action" {
  command = apply
  variables {
    github_repository = null
  }
  assert {
    condition     = output.github_deploy_role_arn == null && output.cap_action_id == null && output.budget_name == "eventpulse-monthly"
    error_message = "no repository: no roles, the budget and the stop Lambda only"
  }
}
