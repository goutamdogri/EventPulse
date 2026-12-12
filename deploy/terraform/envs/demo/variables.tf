variable "region" {
  type = string
}

variable "owner" {
  description = "Who pays for this environment (owner.auto.tfvars, gitignored)."
  type        = string
}

variable "operator_cidrs" {
  description = "The operator's address(es) for the Kubernetes API."
  type        = list(string)
}

variable "edge_cidrs" {
  description = "Who may reach the demo's edge: [\"0.0.0.0/0\"] for a public demo."
  type        = list(string)
  default     = null
}

variable "instance_type" {
  description = "The one node: k3s server and every workload (values-demo.yaml)."
  type        = string
}

variable "root_volume_gb" {
  type    = number
  default = 40
}
