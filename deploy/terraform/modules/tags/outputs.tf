output "tags" {
  description = "The tag map: provider default_tags, every resource, and the EBS volumes of the cluster."
  value       = local.tags
}

output "required_keys" {
  description = "Keys every resource must carry (the tests and the leak check use them)."
  value       = ["project", "env", "owner", "managed_by"]
}
