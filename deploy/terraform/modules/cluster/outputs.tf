output "server_private_ip" {
  description = "The agents join https://<this>:6443."
  value       = aws_instance.server.private_ip
}

output "server_public_ip" {
  description = "The Kubernetes API (6443, operator only) and Envoy's NodePort are reached here."
  value       = aws_instance.server.public_ip
}

output "server_instance_id" {
  value = aws_instance.server.id
}

output "token_parameter" {
  description = "SSM SecureString holding the k3s join token."
  value       = aws_ssm_parameter.token.name
}

output "kubeconfig_parameter" {
  description = "SSM SecureString holding the kubeconfig (\"pending\" until the server has booted)."
  value       = aws_ssm_parameter.kubeconfig.name
}

output "agent_instance_profile" {
  description = "Instance profile of the agent nodes (modules/nodes)."
  value       = aws_iam_instance_profile.agent.name
}

output "ami_id" {
  value = local.ami
}

output "manifests" {
  description = "The add-on manifests k3s applies at boot (for the tests and for review)."
  value       = local.manifests
}

output "server_script" {
  description = "The server's cloud-init script as rendered (no secret in it: the token is read from SSM at boot)."
  value       = local.server_script
}
