variable "region" {
  description = "Where the topics, Lambda and roles live (Budgets itself is global)."
  type        = string
}

variable "owner" {
  description = "Who pays for the account's EventPulse resources (owner.auto.tfvars, gitignored)."
  type        = string
}

variable "alert_emails" {
  description = "Who receives the budget alerts (alerts.auto.tfvars, gitignored: no address in the repository)."
  type        = list(string)
}

variable "alert_thresholds_usd" {
  type    = list(number)
  default = [10, 25, 50]
}

variable "cap_usd" {
  description = "The hard cap (monthly, USD)."
  type        = number
  default     = 60
}

variable "deny_user_names" {
  description = "IAM users (a laptop operator) that lose ec2:RunInstances / StartInstances at the cap, besides the GitHub deploy role."
  type        = list(string)
  default     = []
}

variable "activate_cost_allocation_tags" {
  description = "Activate project, env and session as cost allocation tags: true once AWS has seen them (the day after the first environment ran)."
  type        = bool
  default     = false
}

variable "cap_dry_run" {
  description = "The cap Lambda only logs what it would stop."
  type        = bool
  default     = false
}

variable "github_repository" {
  description = "owner/name of the repository whose workflows get AWS roles through OIDC (null: no roles)."
  type        = string
  default     = null
  validation {
    condition     = var.github_repository == null || can(regex("^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", var.github_repository))
    error_message = "github_repository: owner/name."
  }
}

variable "create_github_oidc_provider" {
  description = "Create the account's token.actions.githubusercontent.com OIDC provider (false when another project already did)."
  type        = bool
  default     = true
}
