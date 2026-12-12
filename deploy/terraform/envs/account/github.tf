# GitHub Actions -> AWS without stored keys (OIDC). Two roles:
#   plan   : read-only, any workflow of the repository (the CI terraform job's plan on pull requests)
#   deploy : creates and destroys the environments; only main (cloud-env.yml's schedule) and the cloud-test / demo
#            GitHub environments (cloud-env.yml create / destroy, deploy.yml: give them required reviewers). The
#            budget cap denies it new instances.
data "aws_caller_identity" "this" {}
data "aws_partition" "this" {}

locals {
  github    = var.github_repository != null
  account   = data.aws_caller_identity.this.account_id
  partition = data.aws_partition.this.partition
  oidc_host = "token.actions.githubusercontent.com"
  oidc_arn  = local.github ? (var.create_github_oidc_provider ? aws_iam_openid_connect_provider.github[0].arn : "arn:${local.partition}:iam::${local.account}:oidc-provider/${local.oidc_host}") : null
}

resource "aws_iam_openid_connect_provider" "github" {
  count          = local.github && var.create_github_oidc_provider ? 1 : 0
  url            = "https://${local.oidc_host}"
  client_id_list = ["sts.amazonaws.com"]
  tags           = module.tags.tags
}

data "aws_iam_policy_document" "github_trust" {
  for_each = local.github ? {
    plan   = ["repo:${var.github_repository}:*"]
    deploy = ["repo:${var.github_repository}:ref:refs/heads/main", "repo:${var.github_repository}:environment:cloud-test", "repo:${var.github_repository}:environment:demo"]
  } : {}
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [local.oidc_arn]
    }
    condition {
      test     = "StringEquals"
      variable = "${local.oidc_host}:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringLike"
      variable = "${local.oidc_host}:sub"
      values   = each.value
    }
  }
}

resource "aws_iam_role" "github_plan" {
  count                = local.github ? 1 : 0
  name                 = "${local.name}-github-plan"
  assume_role_policy   = data.aws_iam_policy_document.github_trust["plan"].json
  max_session_duration = 3600
  tags                 = module.tags.tags
}

resource "aws_iam_role_policy_attachment" "github_plan_read" {
  count      = local.github ? 1 : 0
  role       = aws_iam_role.github_plan[0].name
  policy_arn = "arn:${local.partition}:iam::aws:policy/ReadOnlyAccess"
}

resource "aws_iam_role" "github_deploy" {
  count                = local.github ? 1 : 0
  name                 = "${local.name}-github-deploy"
  assume_role_policy   = data.aws_iam_policy_document.github_trust["deploy"].json
  max_session_duration = 3600
  tags                 = module.tags.tags
}

# PowerUser covers EC2, VPC, ASG, SSM, S3, Lambda; IAM (which it excludes) is granted only on eventpulse-* roles,
# policies and instance profiles, so the role cannot change any other principal or its own permissions.
resource "aws_iam_role_policy_attachment" "github_deploy_power" {
  count      = local.github ? 1 : 0
  role       = aws_iam_role.github_deploy[0].name
  policy_arn = "arn:${local.partition}:iam::aws:policy/PowerUserAccess"
}

resource "aws_iam_role_policy" "github_deploy_iam" {
  count = local.github ? 1 : 0
  name  = "eventpulse-iam-only"
  role  = aws_iam_role.github_deploy[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "EventPulseRolesOnly"
        Effect = "Allow"
        Action = [
          "iam:CreateRole", "iam:DeleteRole", "iam:GetRole", "iam:TagRole", "iam:UntagRole", "iam:UpdateAssumeRolePolicy",
          "iam:PutRolePolicy", "iam:GetRolePolicy", "iam:DeleteRolePolicy", "iam:ListRolePolicies",
          "iam:AttachRolePolicy", "iam:DetachRolePolicy", "iam:ListAttachedRolePolicies", "iam:ListInstanceProfilesForRole",
          "iam:CreateInstanceProfile", "iam:DeleteInstanceProfile", "iam:GetInstanceProfile", "iam:TagInstanceProfile",
          "iam:AddRoleToInstanceProfile", "iam:RemoveRoleFromInstanceProfile", "iam:PassRole",
        ]
        Resource = [
          "arn:${local.partition}:iam::${local.account}:role/eventpulse-*",
          "arn:${local.partition}:iam::${local.account}:instance-profile/eventpulse-*",
        ]
      },
      {
        Sid      = "NeverItself"
        Effect   = "Deny"
        Action   = ["iam:*"]
        Resource = ["arn:${local.partition}:iam::${local.account}:role/${local.name}-github-*"]
      },
      {
        Sid       = "ServiceLinkedRoles"
        Effect    = "Allow"
        Action    = ["iam:CreateServiceLinkedRole"]
        Resource  = "*"
        Condition = { StringEquals = { "iam:AWSServiceName" = ["autoscaling.amazonaws.com", "spot.amazonaws.com"] } }
      },
    ]
  })
}
