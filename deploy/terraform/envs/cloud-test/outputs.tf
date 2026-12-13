output "kubeconfig_parameter" {
  description = "aws ssm get-parameter --with-decryption --name <this> --query Parameter.Value --output text > kubeconfig"
  value       = module.cluster.kubeconfig_parameter
}

output "kube_context" {
  value = "eventpulse-cloud-test"
}

output "envoy_endpoint" {
  description = "The EventPulse edge (Envoy's NodePort on the server's public address; every node answers on it)."
  value       = "http://${module.cluster.server_public_ip}:30080"
}

output "kubernetes_api" {
  value = "https://${module.cluster.server_public_ip}:6443"
}

output "registry" {
  description = "Images come from GHCR: no cloud registry, nothing to log in to here (public packages, or the pull secret of scripts/cloud/create.sh)."
  value       = "ghcr.io"
}

output "tags" {
  description = "The tag map on every resource (the leak check of step 8b searches by it)."
  value       = module.tags.tags
}

output "node_groups" {
  value = { stateful = module.stateful.asg_name, spot = module.spot.asg_name }
}

output "snapshot_bucket" {
  value = module.storage.bucket
}

# for scripts/cloud (step 8b): create.sh waits for expected_nodes and prices sizing; destroy.sh / leak-check.sh use
# session and expires_at
output "session" {
  value = var.session
}

output "expires_at" {
  value = var.expires_at
}

output "expected_nodes" {
  description = "Nodes create.sh waits for: the server, the stateful nodes, the desired spot nodes."
  value       = 1 + var.stateful.count + var.spot.desired
}

output "sizing" {
  description = "What runs, for the hourly estimate of create.sh (instance types, counts, root volumes, public IPv4)."
  value = {
    groups = [
      { name = "server", capacity = "on-demand", instance_types = [var.server_instance_type], count = 1, root_volume_gb = 30 },
      { name = "stateful", capacity = "on-demand", instance_types = var.stateful.instance_types, count = var.stateful.count, root_volume_gb = var.stateful.root_volume_gb },
      { name = "spot", capacity = "spot", instance_types = var.spot.instance_types, count = var.spot.desired, root_volume_gb = var.spot.root_volume_gb },
    ]
  }
}
