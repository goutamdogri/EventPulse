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
