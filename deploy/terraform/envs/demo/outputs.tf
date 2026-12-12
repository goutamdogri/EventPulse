output "kubeconfig_parameter" {
  value = module.cluster.kubeconfig_parameter
}

output "kube_context" {
  value = "eventpulse-demo"
}

output "envoy_endpoint" {
  value = "http://${module.cluster.server_public_ip}:30080"
}

output "kubernetes_api" {
  value = "https://${module.cluster.server_public_ip}:6443"
}

output "registry" {
  value = "ghcr.io"
}

output "tags" {
  value = module.tags.tags
}

# for scripts/cloud (step 8b): the demo is always on, so no session or expiry
output "session" {
  value = null
}

output "expires_at" {
  value = null
}

output "expected_nodes" {
  value = 1
}

output "sizing" {
  value = {
    groups = [{ name = "server", capacity = "on-demand", instance_types = [var.instance_type], count = 1, root_volume_gb = var.root_volume_gb }]
  }
}
