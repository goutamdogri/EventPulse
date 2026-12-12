# Least privilege for the instances:
#   every node   Session Manager (shell without SSH), the EBS CSI driver (its controller runs on any node and calls
#                the EC2 volume APIs with the node's role), read the join token
#   the server   also write the kubeconfig parameter (and nothing else in SSM)
locals {
  assume_ec2 = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
  managed = [
    "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore",
    "arn:aws:iam::aws:policy/service-role/AmazonEBSCSIDriverPolicy",
  ]
}

resource "aws_iam_role" "server" {
  name               = "${var.name}-server"
  assume_role_policy = local.assume_ec2
  tags               = var.tags
}

resource "aws_iam_role" "agent" {
  name               = "${var.name}-agent"
  assume_role_policy = local.assume_ec2
  tags               = var.tags
}

resource "aws_iam_role_policy_attachment" "server" {
  for_each   = toset(local.managed)
  role       = aws_iam_role.server.name
  policy_arn = each.value
}

resource "aws_iam_role_policy_attachment" "agent" {
  for_each   = toset(local.managed)
  role       = aws_iam_role.agent.name
  policy_arn = each.value
}

resource "aws_iam_role_policy" "server" {
  name = "k3s-parameters"
  role = aws_iam_role.server.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Sid = "ReadToken", Effect = "Allow", Action = ["ssm:GetParameter"], Resource = aws_ssm_parameter.token.arn },
      { Sid = "WriteKubeconfig", Effect = "Allow", Action = ["ssm:PutParameter"], Resource = aws_ssm_parameter.kubeconfig.arn },
    ]
  })
}

resource "aws_iam_role_policy" "agent" {
  name = "k3s-token"
  role = aws_iam_role.agent.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Sid = "ReadToken", Effect = "Allow", Action = ["ssm:GetParameter"], Resource = aws_ssm_parameter.token.arn }]
  })
}

resource "aws_iam_instance_profile" "server" {
  name = "${var.name}-server"
  role = aws_iam_role.server.name
  tags = var.tags
}

resource "aws_iam_instance_profile" "agent" {
  name = "${var.name}-agent"
  role = aws_iam_role.agent.name
  tags = var.tags
}
