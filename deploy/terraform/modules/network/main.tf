# Stage 7 step 8a.2 (S7-F3): the network of one environment. A VPC with public subnets only, one per zone, and an
# internet gateway: NO NAT gateway (about $32 a month plus data per gateway, more than the whole burst environment).
# Nodes get public IPv4 addresses to reach GHCR, the k3s download and the AWS APIs; nothing listens on them except
# what the security group below allows (ADR 0033).
#
# One security group for every node:
#   node <-> node    everything (flannel VXLAN 8472/udp, kubelet 10250, the k3s supervisor 6443/9345, NodePorts)
#   6443/tcp         the Kubernetes API, from operator_cidrs only (a validation refuses /0)
#   edge_node_port   Envoy, from edge_cidrs (default: operator_cidrs)
#   egress           anywhere (images, packages, AWS APIs: there is no NAT and no VPC endpoint to narrow it to)
# No SSH: shell access is AWS Systems Manager Session Manager (the instance profile allows it).
data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs        = slice(data.aws_availability_zones.available.names, 0, var.az_count)
  edge_cidrs = coalesce(var.edge_cidrs, var.operator_cidrs)
}

resource "aws_vpc" "this" {
  cidr_block           = var.cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = merge(var.tags, { Name = var.name })
}

resource "aws_internet_gateway" "this" {
  vpc_id = aws_vpc.this.id
  tags   = merge(var.tags, { Name = var.name })
}

resource "aws_subnet" "public" {
  count             = var.az_count
  vpc_id            = aws_vpc.this.id
  availability_zone = local.azs[count.index]
  cidr_block        = cidrsubnet(var.cidr, 4, count.index)
  # the nodes need a public address: no NAT gateway (above)
  #trivy:ignore:AVD-AWS-0164
  map_public_ip_on_launch = true
  tags                    = merge(var.tags, { Name = "${var.name}-public-${local.azs[count.index]}", tier = "public" })
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.this.id
  tags   = merge(var.tags, { Name = "${var.name}-public" })
}

resource "aws_route" "internet" {
  route_table_id         = aws_route_table.public.id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.this.id
}

resource "aws_route_table_association" "public" {
  count          = var.az_count
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_security_group" "nodes" {
  name        = "${var.name}-nodes"
  description = "EventPulse k3s nodes: node to node, the k3s API from the operator, Envoy from the edge CIDRs"
  vpc_id      = aws_vpc.this.id
  tags        = merge(var.tags, { Name = "${var.name}-nodes" })
}

resource "aws_vpc_security_group_ingress_rule" "self" {
  security_group_id            = aws_security_group.nodes.id
  description                  = "node to node (flannel, kubelet, k3s supervisor, NodePorts)"
  ip_protocol                  = "-1"
  referenced_security_group_id = aws_security_group.nodes.id
  tags                         = var.tags
}

resource "aws_vpc_security_group_ingress_rule" "k3s_api" {
  for_each          = toset(var.operator_cidrs)
  security_group_id = aws_security_group.nodes.id
  description       = "Kubernetes API from the operator"
  ip_protocol       = "tcp"
  from_port         = 6443
  to_port           = 6443
  cidr_ipv4         = each.value
  tags              = var.tags
}

resource "aws_vpc_security_group_ingress_rule" "edge" {
  for_each          = toset(local.edge_cidrs)
  security_group_id = aws_security_group.nodes.id
  description       = "Envoy NodePort (the EventPulse edge)"
  ip_protocol       = "tcp"
  from_port         = var.edge_node_port
  to_port           = var.edge_node_port
  #trivy:ignore:AVD-AWS-0107 the edge may be opened to the internet on purpose (edge_cidrs); the default is the operator only
  cidr_ipv4 = each.value
  tags      = var.tags
}

resource "aws_vpc_security_group_egress_rule" "all" {
  security_group_id = aws_security_group.nodes.id
  description       = "egress anywhere: images (GHCR, Docker Hub), k3s, AWS APIs; no NAT or VPC endpoints to narrow it"
  ip_protocol       = "-1"
  #trivy:ignore:AVD-AWS-0104 nodes pull images and talk to AWS APIs over the internet (no NAT gateway, ADR 0033)
  cidr_ipv4 = "0.0.0.0/0"
  tags      = var.tags
}
