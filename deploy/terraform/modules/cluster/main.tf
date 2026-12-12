# Stage 7 step 8a.2 (S7-F3): the k3s server of one environment. One on-demand instance; cloud-init (user data,
# templates/server.sh.tftpl) installs the pinned k3s, drops the add-on manifests k3s applies by itself (the EBS CSI
# driver with every volume tagged, the ebs-gp3 StorageClass the charts use, the spot termination handler), and
# exports the kubeconfig (public address, context var.kube_context) to SSM Parameter Store.
#
# The join token is generated here and stored as a SecureString: the server and the agents read it at boot, so it is
# never in user data. It is in the Terraform state too (the state bucket is private and encrypted, bootstrap/).
# The kubeconfig parameter is created here (so destroy removes it) and filled by the server ("pending" until then).
data "aws_ssm_parameter" "al2023" {
  count = var.ami_id == null ? 1 : 0
  name  = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

locals {
  # a public AMI id, not a secret (the parameter is a plain String: insecure_value is its value, unmasked)
  ami          = var.ami_id != null ? var.ami_id : data.aws_ssm_parameter.al2023[0].insecure_value
  param_prefix = "/eventpulse/${var.env}"
  manifests = join("\n---\n", compact([
    yamlencode({
      apiVersion = "helm.cattle.io/v1"
      kind       = "HelmChart"
      metadata   = { name = "aws-ebs-csi-driver", namespace = "kube-system" }
      spec = {
        repo            = "https://kubernetes-sigs.github.io/aws-ebs-csi-driver"
        chart           = "aws-ebs-csi-driver"
        version         = var.ebs_csi_chart_version
        targetNamespace = "kube-system"
        valuesContent = yamlencode({
          # every volume the driver creates carries the standard tags: the leak check (8b) finds forgotten ones
          controller = { region = var.region, replicaCount = 1, extraVolumeTags = var.tags }
          node       = { tolerateAllTaints = true }
        })
      }
    }),
    yamlencode({
      apiVersion           = "storage.k8s.io/v1"
      kind                 = "StorageClass"
      metadata             = { name = "ebs-gp3" }
      provisioner          = "ebs.csi.aws.com"
      parameters           = { type = "gp3", encrypted = "true", "csi.storage.k8s.io/fstype" = "ext4" }
      reclaimPolicy        = "Delete"
      volumeBindingMode    = "WaitForFirstConsumer"
      allowVolumeExpansion = true
    }),
    var.spot_termination_handler ? yamlencode({
      apiVersion = "helm.cattle.io/v1"
      kind       = "HelmChart"
      metadata   = { name = "aws-node-termination-handler", namespace = "kube-system" }
      spec = {
        repo            = "https://aws.github.io/eks-charts"
        chart           = "aws-node-termination-handler"
        version         = var.nth_chart_version
        targetNamespace = "kube-system"
        valuesContent = yamlencode({
          # IMDS mode: a DaemonSet on the spot nodes watches their own metadata for the 2-minute notice
          enableSpotInterruptionDraining = true
          enableRebalanceMonitoring      = true
          enableRebalanceDraining        = true
          enableScheduledEventDraining   = true
          nodeSelector                   = { "eventpulse.io/capacity" = "spot" }
          tolerations                    = [{ operator = "Exists" }]
        })
      }
    }) : "",
  ]))
}

locals {
  server_script = templatefile("${path.module}/templates/server.sh.tftpl", {
    region         = var.region
    k3s_version    = var.k3s_version
    token_param    = aws_ssm_parameter.token.name
    kube_param     = aws_ssm_parameter.kubeconfig.name
    kube_context   = var.kube_context
    capacity_label = var.server_capacity_label
    taint          = var.server_runs_workloads ? "" : "CriticalAddonsOnly=true:NoExecute"
    manifests      = local.manifests
  })
}

resource "random_password" "token" {
  length  = 48
  special = false
}

resource "aws_ssm_parameter" "token" {
  name        = "${local.param_prefix}/k3s-token"
  description = "k3s join token of ${var.name}"
  type        = "SecureString"
  value       = random_password.token.result
  tags        = var.tags
}

resource "aws_ssm_parameter" "kubeconfig" {
  name        = "${local.param_prefix}/kubeconfig"
  description = "kubeconfig of ${var.name} (written by the server at boot; scripts/cloud/create.sh reads it)"
  type        = "SecureString"
  # a kubeconfig (CA + client certificate + key) is larger than the 4 KB of the standard tier
  tier  = "Intelligent-Tiering"
  value = "pending"
  tags  = var.tags
  lifecycle {
    ignore_changes = [value]
  }
}

resource "aws_instance" "server" {
  ami                         = local.ami
  instance_type               = var.instance_type
  subnet_id                   = var.subnet_id
  vpc_security_group_ids      = [var.security_group_id]
  iam_instance_profile        = aws_iam_instance_profile.server.name
  user_data_base64            = base64gzip(local.server_script)
  user_data_replace_on_change = true

  metadata_options {
    http_tokens = "required"
    # 2: pods (the CSI driver, the termination handler) reach the instance metadata through one more hop
    http_put_response_hop_limit = 2
    http_endpoint               = "enabled"
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.root_volume_gb
    encrypted             = true
    delete_on_termination = true
    tags                  = merge(var.tags, { Name = "${var.name}-server" })
  }

  tags = merge(var.tags, { Name = "${var.name}-server", role = "k3s-server", "eventpulse.io/capacity" = var.server_capacity_label })

  lifecycle {
    # a new AMI release must not replace the control plane on the next plan
    ignore_changes = [ami]
  }
}
