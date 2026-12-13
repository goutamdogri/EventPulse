# Stage 7 step 8a.5: the agent node groups. Mock AWS provider.
mock_provider "aws" {}

variables {
  name              = "eventpulse-test-spot"
  region            = "ap-south-1"
  tags              = { project = "eventpulse", env = "test", owner = "platform", managed_by = "terraform" }
  capacity          = "spot"
  instance_types    = ["m6a.large", "m5a.large"]
  desired           = 3
  min               = 0
  max               = 8
  subnet_ids        = ["subnet-a", "subnet-b", "subnet-c"]
  security_group_id = "sg-0123"
  instance_profile  = "eventpulse-test-agent"
  ami_id            = "ami-0123456789abcdef0"
  server_private_ip = "10.42.0.10"
  token_parameter   = "/eventpulse/test/k3s-token"
}

run "spot_group" {
  command = apply
  assert {
    condition     = aws_autoscaling_group.this.capacity_rebalance && aws_autoscaling_group.this.mixed_instances_policy[0].instances_distribution[0].on_demand_percentage_above_base_capacity == 0 && aws_autoscaling_group.this.mixed_instances_policy[0].instances_distribution[0].on_demand_base_capacity == 0
    error_message = "the spot group is 100% spot with capacity rebalancing"
  }
  assert {
    condition     = length(aws_autoscaling_group.this.mixed_instances_policy[0].launch_template[0].override) == 2
    error_message = "every instance type is a spot pool"
  }
  assert {
    condition     = strcontains(output.script, "eventpulse.io/capacity=spot:NoSchedule") && strcontains(output.script, "eventpulse.io/capacity=spot\"")
    error_message = "spot nodes are labelled and tainted (only the stateless pods tolerate it)"
  }
}

run "launch_template_hardened_and_tagged" {
  command = apply
  assert {
    condition     = aws_launch_template.this.metadata_options[0].http_tokens == "required" && aws_launch_template.this.block_device_mappings[0].ebs[0].encrypted == "true"
    error_message = "IMDSv2 only, encrypted volumes"
  }
  assert {
    condition     = alltrue([for ts in aws_launch_template.this.tag_specifications : alltrue([for k in ["project", "env", "owner", "managed_by"] : contains(keys(ts.tags), k)])])
    error_message = "instances, volumes and interfaces launched by the group carry the standard tags"
  }
  assert {
    condition     = alltrue([for k in ["project", "env", "owner", "managed_by"] : contains([for t in aws_autoscaling_group.this.tag : t.key if t.propagate_at_launch], k)])
    error_message = "the group propagates the standard tags"
  }
}

run "on_demand_group" {
  command = apply
  variables {
    name     = "eventpulse-test-stateful"
    capacity = "on-demand"
    min      = null
    max      = null
  }
  assert {
    condition     = !aws_autoscaling_group.this.capacity_rebalance && aws_autoscaling_group.this.mixed_instances_policy[0].instances_distribution[0].on_demand_percentage_above_base_capacity == 100
    error_message = "the stateful group is on-demand only"
  }
  assert {
    condition     = !strcontains(output.script, "NoSchedule") && strcontains(output.script, "eventpulse.io/capacity=on-demand")
    error_message = "on-demand nodes are labelled, not tainted (the data plane selects them, ep-data.yaml)"
  }
}

run "unknown_capacity_refused" {
  command = plan
  variables {
    capacity = "reserved"
  }
  expect_failures = [var.capacity]
}
