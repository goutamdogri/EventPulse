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
