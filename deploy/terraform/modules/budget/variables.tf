variable "name" {
  description = "Name prefix of the budget, topics, Lambda and roles."
  type        = string
  default     = "eventpulse"
}

variable "tags" {
  description = "The standard tag map (modules/tags)."
  type        = map(string)
}

variable "emails" {
  description = "Who gets the budget alerts (each address confirms its SNS subscription once)."
  type        = list(string)
  validation {
    condition     = length(var.emails) > 0 && alltrue([for e in var.emails : can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", e))])
    error_message = "at least one valid email address: an alarm nobody receives is not an alarm."
  }
}

variable "alert_thresholds_usd" {
  description = "Actual monthly spend that triggers an alert (PRD: $10, $25, $50)."
  type        = list(number)
  default     = [10, 25, 50]
}

variable "cap_usd" {
  description = "The hard cap: the monthly budget limit, the forecast alert, and the spend at which the cap action and the stop Lambda run."
  type        = number
  default     = 60
  validation {
    condition     = var.cap_usd > 0
    error_message = "cap_usd must be positive."
  }
}

variable "cost_filter_tag" {
  description = "The cost allocation tag (key = value) the budget counts. The tag must be activated once in Billing (activate_cost_allocation_tags)."
  type        = object({ key = string, value = string })
  default     = { key = "project", value = "eventpulse" }
}

variable "deny_role_names" {
  description = "IAM roles that lose ec2:RunInstances / ec2:StartInstances at the cap (the Terraform / CI role)."
  type        = list(string)
  default     = []
}

variable "deny_user_names" {
  description = "IAM users that lose ec2:RunInstances / ec2:StartInstances at the cap (a laptop operator's user)."
  type        = list(string)
  default     = []
}

variable "activate_cost_allocation_tags" {
  description = "Activate project, env and session as cost allocation tags. Only possible once AWS has seen the tags on a resource (up to 24 h after the first apply): leave false on the very first apply."
  type        = bool
  default     = false
}

variable "dry_run" {
  description = "The stop Lambda only logs what it would stop (a rehearsal)."
  type        = bool
  default     = false
}

variable "log_retention_days" {
  type    = number
  default = 14
}
