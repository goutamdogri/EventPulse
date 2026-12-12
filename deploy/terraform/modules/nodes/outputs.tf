output "asg_name" {
  value = aws_autoscaling_group.this.name
}

output "capacity" {
  value = var.capacity
}

output "launch_template_id" {
  value = aws_launch_template.this.id
}

output "script" {
  description = "The agents' cloud-init script as rendered (no secret in it)."
  value       = local.script
}
