variable "name" {
  description = "Name prefix (eventpulse-<env>)."
  type        = string
}

variable "tags" {
  description = "The standard tag map (modules/tags)."
  type        = map(string)
}

variable "cidr" {
  description = "VPC CIDR."
  type        = string
  default     = "10.42.0.0/16"
}

variable "az_count" {
  description = "Public subnets, one per availability zone (the charts spread pods over zones)."
  type        = number
  default     = 3
  validation {
    condition     = var.az_count >= 1 && var.az_count <= 3
    error_message = "az_count: 1 to 3."
  }
}

variable "operator_cidrs" {
  description = "Who may reach the Kubernetes API (6443): the operator's own address(es), never the whole internet."
  type        = list(string)
  validation {
    condition     = length(var.operator_cidrs) > 0 && alltrue([for c in var.operator_cidrs : can(cidrhost(c, 0)) && !endswith(c, "/0")])
    error_message = "operator_cidrs: at least one CIDR, none of them /0 (the k3s API is never open to the internet)."
  }
}

variable "edge_cidrs" {
  description = "Who may reach Envoy's NodePort: the operator by default; [\"0.0.0.0/0\"] opens the edge to the internet."
  type        = list(string)
  default     = null
}

variable "edge_node_port" {
  description = "Envoy's NodePort (deploy/helm/envoy/values.yaml)."
  type        = number
  default     = 30080
}
