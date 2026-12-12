variable "name" {
  description = "Name of this node group (eventpulse-<env>-spot, eventpulse-<env>-stateful)."
  type        = string
}

variable "region" {
  description = "AWS region (the agents' aws cli)."
  type        = string
}

variable "tags" {
  description = "The standard tag map (modules/tags)."
  type        = map(string)
}

variable "capacity" {
  description = "spot: the stateless pods (tainted, only they tolerate it); on-demand: the data plane and observability."
  type        = string
  validation {
    condition     = contains(["spot", "on-demand"], var.capacity)
    error_message = "capacity: spot or on-demand."
  }
}

variable "instance_types" {
  description = "Instance types, in order of preference. Several types for spot: more capacity pools, fewer interruptions."
  type        = list(string)
  validation {
    condition     = length(var.instance_types) > 0
    error_message = "at least one instance type."
  }
}

variable "desired" {
  type = number
}

variable "min" {
  type    = number
  default = null
}

variable "max" {
  type    = number
  default = null
}

variable "subnet_ids" {
  description = "Subnets (one per zone): the group spreads over them."
  type        = list(string)
}

variable "security_group_id" {
  type = string
}

variable "instance_profile" {
  description = "Agent instance profile (modules/cluster)."
  type        = string
}

variable "ami_id" {
  description = "AMI (modules/cluster's, so server and agents run the same OS)."
  type        = string
}

variable "server_private_ip" {
  type = string
}

variable "token_parameter" {
  description = "SSM parameter of the k3s join token."
  type        = string
}

variable "k3s_version" {
  type    = string
  default = "v1.37.2+k3s1"
}

variable "root_volume_gb" {
  type    = number
  default = 30
}
