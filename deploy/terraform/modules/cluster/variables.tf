variable "name" {
  description = "Name prefix (eventpulse-<env>)."
  type        = string
}

variable "env" {
  description = "Environment name: the SSM parameter paths (/eventpulse/<env>/...)."
  type        = string
}

variable "region" {
  description = "AWS region (the CSI driver and the instances' aws cli need it)."
  type        = string
}

variable "tags" {
  description = "The standard tag map (modules/tags): every resource, and every EBS volume the CSI driver creates."
  type        = map(string)
}

variable "subnet_id" {
  description = "Public subnet of the server."
  type        = string
}

variable "security_group_id" {
  description = "The nodes' security group (modules/network)."
  type        = string
}

variable "instance_type" {
  description = "Server instance type (on-demand: the control plane must not be reclaimed)."
  type        = string
  default     = "t3a.medium"
}

variable "root_volume_gb" {
  description = "Server root volume (gp3, encrypted): images, k3s's datastore, local-path volumes if any."
  type        = number
  default     = 30
}

variable "ami_id" {
  description = "AMI; default the latest Amazon Linux 2023 x86_64 (the images are linux/amd64)."
  type        = string
  default     = null
}

variable "k3s_version" {
  description = "Pinned k3s release (the same Kubernetes minor as local k3d: deploy/k3d/cluster.yaml)."
  type        = string
  default     = "v1.37.2+k3s1"
}

variable "server_runs_workloads" {
  description = "false: the server is tainted CriticalAddonsOnly (only k3s's own add-ons run there); true: one-node clusters (demo)."
  type        = bool
  default     = false
}

variable "server_capacity_label" {
  description = "eventpulse.io/capacity label of the server node (the data plane selects on-demand nodes)."
  type        = string
  default     = "on-demand"
}

variable "kube_context" {
  description = "Context, cluster and user name in the exported kubeconfig (deploy.yml: CLOUD_TEST_KUBE_CONTEXT)."
  type        = string
}

variable "spot_termination_handler" {
  description = "Install the AWS node termination handler for spot nodes (a spot notice or rebalance hint drains the node)."
  type        = bool
  default     = true
}

variable "ebs_csi_chart_version" {
  description = "aws-ebs-csi-driver Helm chart (installed by k3s's Helm controller)."
  type        = string
  default     = "2.40.0"
}

variable "nth_chart_version" {
  description = "aws-node-termination-handler Helm chart."
  type        = string
  default     = "0.27.2"
}
