variable "region" {
  type = string
}

variable "owner" {
  description = "Who pays for this environment (owner.auto.tfvars, gitignored)."
  type        = string
}

variable "session" {
  description = "Run id of this burst (scripts/cloud/create.sh)."
  type        = string
}

variable "expires_at" {
  description = "RFC 3339 UTC; scripts/cloud/create.sh sets now + 8 h. The auto-destroy job (8b) destroys the environment after it."
  type        = string
}

variable "operator_cidrs" {
  description = "The operator's address(es) for the Kubernetes API (create.sh: the current public IP /32)."
  type        = list(string)
}

variable "edge_cidrs" {
  description = "Who may reach Envoy (default the operator only)."
  type        = list(string)
  default     = null
}

variable "az_count" {
  type    = number
  default = 3
}

variable "server_instance_type" {
  type = string
}

variable "stateful" {
  description = "On-demand nodes for the data plane and observability."
  type = object({
    instance_types = list(string)
    count          = number
    root_volume_gb = optional(number, 40)
  })
}

variable "spot" {
  description = "Spot nodes for the stateless services."
  type = object({
    instance_types = list(string)
    desired        = number
    max            = number
    root_volume_gb = optional(number, 30)
  })
}

variable "snapshots" {
  description = "Create the snapshot bucket (modules/storage)."
  type        = bool
  default     = false
}
