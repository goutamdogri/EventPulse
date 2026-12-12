# Stage 7 step 8a.3 (S7-F3): the burst environment for the load and chaos tests. Created for one session by
# scripts/cloud/create.sh (step 8b) and destroyed after it; expires_at (now + 8 h) is on every resource.
#
#   network   VPC, a public subnet in each of az_count zones, no NAT gateway, one security group
#   cluster   the k3s server (on-demand, tainted: only k3s's own add-ons), kubeconfig and token in SSM
#   stateful  on-demand agents, eventpulse.io/capacity=on-demand: Kafka, Postgres, Redis, ClickHouse, observability
#   spot      spot agents, eventpulse.io/capacity=spot (tainted): the stateless services
#   storage   optional snapshot bucket
# Then the same charts as local: helmfile -e cloud-test apply (deploy/helm/environments/cloud-test).
locals {
  env  = "cloud-test"
  name = "eventpulse-${local.env}"
}

module "tags" {
  source     = "../../modules/tags"
  env        = local.env
  owner      = var.owner
  burst      = true
  session    = var.session
  expires_at = var.expires_at
}

module "network" {
  source         = "../../modules/network"
  name           = local.name
  tags           = module.tags.tags
  az_count       = var.az_count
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
  instance_type         = var.server_instance_type
  server_runs_workloads = false
  kube_context          = local.name
}

module "stateful" {
  source            = "../../modules/nodes"
  name              = "${local.name}-stateful"
  region            = var.region
  tags              = module.tags.tags
  capacity          = "on-demand"
  instance_types    = var.stateful.instance_types
  desired           = var.stateful.count
  root_volume_gb    = var.stateful.root_volume_gb
  subnet_ids        = module.network.subnet_ids
  security_group_id = module.network.security_group_id
  instance_profile  = module.cluster.agent_instance_profile
  ami_id            = module.cluster.ami_id
  server_private_ip = module.cluster.server_private_ip
  token_parameter   = module.cluster.token_parameter
}

module "spot" {
  source            = "../../modules/nodes"
  name              = "${local.name}-spot"
  region            = var.region
  tags              = module.tags.tags
  capacity          = "spot"
  instance_types    = var.spot.instance_types
  desired           = var.spot.desired
  min               = 0
  max               = var.spot.max
  root_volume_gb    = var.spot.root_volume_gb
  subnet_ids        = module.network.subnet_ids
  security_group_id = module.network.security_group_id
  instance_profile  = module.cluster.agent_instance_profile
  ami_id            = module.cluster.ami_id
  server_private_ip = module.cluster.server_private_ip
  token_parameter   = module.cluster.token_parameter
}

module "storage" {
  source  = "../../modules/storage"
  enabled = var.snapshots
  name    = local.name
  tags    = module.tags.tags
}
