# Stage 7 step 8a.2 (S7-F3): one group of k3s agent nodes. An Auto Scaling group with a launch template; cloud-init
# (templates/agent.sh.tftpl) joins the pinned k3s with the group's labels:
#
#   spot        eventpulse.io/capacity=spot + taint eventpulse.io/capacity=spot:NoSchedule: only the stateless pods
#               tolerate it (deploy/helm/environments/cloud-test/apps.yaml). Every on-demand share is 0, several
#               instance types (price-capacity-optimized), capacity_rebalance: the group starts a replacement when
#               AWS signals a higher interruption risk, and the termination handler (modules/cluster) drains a node
#               on its 2-minute notice
#   on-demand   eventpulse.io/capacity=on-demand, no taint: Kafka, Postgres, Redis, ClickHouse select it
#               (environments/cloud-test/ep-data.yaml); observability lands there too
locals {
  spot = var.capacity == "spot"
  min  = coalesce(var.min, var.desired)
  max  = coalesce(var.max, var.desired)
  script = templatefile("${path.module}/templates/agent.sh.tftpl", {
    region      = var.region
    k3s_version = var.k3s_version
    server_ip   = var.server_private_ip
    token_param = var.token_parameter
    capacity    = var.capacity
    taint       = local.spot ? "eventpulse.io/capacity=spot:NoSchedule" : ""
  })
}

resource "aws_launch_template" "this" {
  name_prefix            = "${var.name}-"
  image_id               = var.ami_id
  update_default_version = true
  iam_instance_profile {
    name = var.instance_profile
  }
  network_interfaces {
    # no NAT gateway: the nodes pull images through their own public address (modules/network)
    associate_public_ip_address = true
    security_groups             = [var.security_group_id]
    delete_on_termination       = true
  }
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
    http_endpoint               = "enabled"
  }
  block_device_mappings {
    device_name = "/dev/xvda"
    ebs {
      volume_type           = "gp3"
      volume_size           = var.root_volume_gb
      encrypted             = true
      delete_on_termination = true
    }
  }
  user_data = base64gzip(local.script)
  tag_specifications {
    resource_type = "instance"
    tags          = merge(var.tags, { Name = var.name, role = "k3s-agent", "eventpulse.io/capacity" = var.capacity })
  }
  tag_specifications {
    resource_type = "volume"
    tags          = merge(var.tags, { Name = var.name })
  }
  tag_specifications {
    resource_type = "network-interface"
    tags          = merge(var.tags, { Name = var.name })
  }
  tags = var.tags
}

# the group's tags are `tag` blocks built from var.tags (dynamic below), which the rule cannot see; the module's test
# checks that every standard tag is propagated at launch
# tflint-ignore: aws_resource_missing_tags
resource "aws_autoscaling_group" "this" {
  name                = var.name
  vpc_zone_identifier = var.subnet_ids
  desired_capacity    = var.desired
  min_size            = local.min
  max_size            = local.max
  capacity_rebalance  = local.spot
  health_check_type   = "EC2"
  # the cluster, not the group, decides when a node is usable (the readiness of the pods on it)
  wait_for_capacity_timeout = "0"

  mixed_instances_policy {
    instances_distribution {
      on_demand_base_capacity                  = local.spot ? 0 : local.max
      on_demand_percentage_above_base_capacity = local.spot ? 0 : 100
      spot_allocation_strategy                 = "price-capacity-optimized"
    }
    launch_template {
      launch_template_specification {
        launch_template_id = aws_launch_template.this.id
        version            = "$Latest"
      }
      dynamic "override" {
        for_each = var.instance_types
        content {
          instance_type = override.value
        }
      }
    }
  }

  dynamic "tag" {
    for_each = merge(var.tags, { Name = var.name })
    content {
      key                 = tag.key
      value               = tag.value
      propagate_at_launch = true
    }
  }

  lifecycle {
    # the group's instances are replaced by an instance refresh (scripts/cloud, 8b), never by a plan
    ignore_changes = [desired_capacity]
  }
}
