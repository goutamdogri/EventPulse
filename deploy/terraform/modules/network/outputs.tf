output "vpc_id" {
  value = aws_vpc.this.id
}

output "subnet_ids" {
  description = "Public subnets, in the order of azs."
  value       = aws_subnet.public[*].id
}

output "azs" {
  value = local.azs
}

output "security_group_id" {
  description = "The nodes' security group."
  value       = aws_security_group.nodes.id
}

output "edge_cidrs" {
  value = local.edge_cidrs
}
