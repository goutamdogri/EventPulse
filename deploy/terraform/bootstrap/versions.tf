terraform {
  # >= 1.10: S3 native state locking (use_lockfile), no DynamoDB table
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
  # Local state for the first apply; then `cp backend.tf.example backend.tf && terraform init -migrate-state`
  # moves this root's own state into the bucket it created (README.md).
}

provider "aws" {
  region = var.region
  default_tags {
    tags = module.tags.tags
  }
}
