variable "enabled" {
  description = "Create the snapshot bucket (off by default: nothing in the test environments needs backups)."
  type        = bool
  default     = false
}

variable "name" {
  description = "Bucket name prefix; the account id is appended (bucket names are global)."
  type        = string
}

variable "tags" {
  type = map(string)
}

variable "expire_days" {
  description = "Snapshots older than this are deleted."
  type        = number
  default     = 3
}
