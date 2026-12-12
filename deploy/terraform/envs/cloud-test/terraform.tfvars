# cloud-test sizing (Stage 7 step 8a). The three on-demand stateful nodes dominate the hourly cost; spot prices move.
# Price it in the AWS pricing calculator for the region before the first apply (ADR 0033); the budget of step 8b caps
# the session. EBS volumes and public IPv4 addresses are billed while they exist.
# Not here: owner (owner.auto.tfvars), session, expires_at, operator_cidrs (scripts/cloud/create.sh sets them).
region               = "ap-south-1"
az_count             = 3
server_instance_type = "t3a.medium"

# the data plane + observability (ep-data and ep-observability quotas: ~16 CPU / 36 GiB of requests at most)
stateful = {
  instance_types = ["m6a.xlarge"]
  count          = 3
  root_volume_gb = 40
}

# the stateless services; HPA headroom up to max (load tests): several families = more spot pools
spot = {
  instance_types = ["m6a.large", "m5a.large", "m6i.large", "m5.large", "c6a.xlarge"]
  desired        = 3
  max            = 8
  root_volume_gb = 30
}

snapshots = false
