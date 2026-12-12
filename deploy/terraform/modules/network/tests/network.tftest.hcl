# Stage 7 step 8a.5: the network. Mock AWS provider: no credentials, nothing created.
mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = { names = ["ap-south-1a", "ap-south-1b", "ap-south-1c"] }
  }
}

variables {
  name           = "eventpulse-test"
  tags           = { project = "eventpulse", env = "test", owner = "platform", managed_by = "terraform" }
  operator_cidrs = ["203.0.113.7/32"]
}

run "public_subnets_per_zone_no_nat" {
  command = apply
  assert {
    condition     = length(aws_subnet.public) == 3 && length(distinct(aws_subnet.public[*].availability_zone)) == 3
    error_message = "one public subnet per zone"
  }
  assert {
    condition     = aws_route.internet.gateway_id == aws_internet_gateway.this.id && aws_route.internet.nat_gateway_id == null
    error_message = "the default route goes to the internet gateway, never a NAT gateway"
  }
}

run "every_resource_tagged" {
  command = apply
  assert {
    condition = alltrue(flatten([
      for t in concat([aws_vpc.this.tags, aws_internet_gateway.this.tags, aws_route_table.public.tags, aws_security_group.nodes.tags,
        aws_vpc_security_group_ingress_rule.self.tags, aws_vpc_security_group_egress_rule.all.tags],
      aws_subnet.public[*].tags, [for r in aws_vpc_security_group_ingress_rule.k3s_api : r.tags], [for r in aws_vpc_security_group_ingress_rule.edge : r.tags]) :
      [for k in ["project", "env", "owner", "managed_by"] : contains(keys(t), k)]
    ]))
    error_message = "a network resource is missing a standard tag"
  }
}

run "k3s_api_only_from_the_operator" {
  command = apply
  assert {
    condition     = alltrue([for r in aws_vpc_security_group_ingress_rule.k3s_api : r.cidr_ipv4 != "0.0.0.0/0" && r.from_port == 6443])
    error_message = "the Kubernetes API must never be open to the internet"
  }
  assert {
    condition     = keys(aws_vpc_security_group_ingress_rule.edge) == ["203.0.113.7/32"]
    error_message = "the edge defaults to the operator's address"
  }
}

run "k3s_api_open_to_the_internet_is_refused" {
  command = plan
  variables {
    operator_cidrs = ["0.0.0.0/0"]
  }
  expect_failures = [var.operator_cidrs]
}

run "public_edge_on_purpose" {
  command = apply
  variables {
    edge_cidrs = ["0.0.0.0/0"]
    az_count   = 2
  }
  assert {
    condition     = keys(aws_vpc_security_group_ingress_rule.edge) == ["0.0.0.0/0"] && length(aws_subnet.public) == 2
    error_message = "edge_cidrs opens only Envoy's NodePort"
  }
  assert {
    condition     = alltrue([for r in aws_vpc_security_group_ingress_rule.k3s_api : r.cidr_ipv4 == "203.0.113.7/32"])
    error_message = "opening the edge must not open the API"
  }
}
