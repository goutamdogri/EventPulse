variable "region" {
  description = "AWS region of the state bucket (the same as the environments)."
  type        = string
}

variable "owner" {
  description = "Who answers for the state bucket."
  type        = string
}

variable "bucket_name" {
  description = "State bucket name; default eventpulse-tfstate-<account id> (globally unique)."
  type        = string
  default     = null
}

variable "noncurrent_version_days" {
  description = "Days an old state version is kept (rollback of a bad apply)."
  type        = number
  default     = 30
}
