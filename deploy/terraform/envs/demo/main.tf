# Stage 7 step 8a.3 (S7-F3): the always-on demo. ONE on-demand instance runs the k3s server and every workload
# (deploy/helm/environments/demo: one replica of everything, small sizes), in one zone; no agents, no spot (a demo
# that loses its only node to a spot reclaim is down). Not a burst environment: no expires_at, and the budget of
# step 8b caps it instead. The same modules as cloud-test, sized down.
locals {
  env  = "demo"
  name = "eventpulse-${local.env}"
}

module "tags" {
  source = "../../modules/tags"
  env    = local.env
  owner  = var.owner
}

module "network" {
  source         = "../../modules/network"
  name           = local.name
  tags           = module.tags.tags
  az_count       = 1
  operator_cidrs = var.operator_cidrs
  edge_cidrs     = var.edge_cidrs
}

module "cluster" {
  source                = "../../modules/cluster"
  name                  = local.name
  env                   = local.env
  region                = var.region
  tags                  = module.tags.tags
  subnet_id             = module.network.subnet_ids[0]
  security_group_id     = module.network.security_group_id
  instance_type         = var.instance_type
  root_volume_gb        = var.root_volume_gb
  server_runs_workloads = true
  server_capacity_label = "on-demand"
  # no spot nodes to drain
  spot_termination_handler = false
  kube_context             = local.name
}
