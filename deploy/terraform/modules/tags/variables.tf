variable "env" {
  description = "Environment name (cloud-test, demo)."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,30}$", var.env))
    error_message = "env: lower case letters, digits and dashes."
  }
}

variable "owner" {
  description = "Who pays for and answers for these resources (a person or team handle)."
  type        = string
  validation {
    condition     = length(trimspace(var.owner)) > 0
    error_message = "owner must not be empty: every resource needs someone responsible for it."
  }
}

variable "burst" {
  description = "A burst environment (created for one test session, destroyed after): session and expires_at are then required."
  type        = bool
  default     = false
}

variable "session" {
  description = "Run id of a burst environment (scripts/cloud/create.sh sets it)."
  type        = string
  default     = null
}

variable "expires_at" {
  description = "RFC 3339 UTC time after which a burst environment may be destroyed by the auto-destroy job (step 8b)."
  type        = string
  default     = null
  validation {
    condition     = var.expires_at == null || can(regex("^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}Z$", var.expires_at))
    error_message = "expires_at must be RFC 3339 UTC, e.g. 2026-12-12T20:00:00Z."
  }
}

variable "extra" {
  description = "More tags (they never override the standard ones)."
  type        = map(string)
  default     = {}
}
