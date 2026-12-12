# Stage 7 step 8a (S7-F3): the standard tag map of every EventPulse cloud resource. The envs pass it to the AWS
# provider's default_tags AND every module sets it explicitly on what it creates (the tests check it); the cluster
# also stamps it on the EBS volumes the CSI driver creates (StorageClass tagSpecification_N), which Terraform never
# sees: the leak check of step 8b finds them by these tags.
locals {
  standard = merge(
    {
      project    = "eventpulse"
      env        = var.env
      owner      = var.owner
      managed_by = "terraform"
    },
    var.session == null ? {} : { session = var.session },
    var.expires_at == null ? {} : { expires_at = var.expires_at },
  )
  tags = merge(var.extra, local.standard)
}

# a burst environment without a session or an expiry would never be cleaned up automatically
resource "terraform_data" "burst_guard" {
  count = var.burst ? 1 : 0
  lifecycle {
    precondition {
      condition     = var.session != null && var.expires_at != null
      error_message = "A burst environment needs session and expires_at (scripts/cloud/create.sh sets both; by hand: -var session=... -var expires_at=$(date -u -d +8hours +%Y-%m-%dT%H:%M:%SZ))."
    }
  }
}
