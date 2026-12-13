terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
  # Partial configuration: bucket and region come from backend.hcl (copy backend.hcl.example), so no account id is
  # in the repository.  terraform init -backend-config=backend.hcl
  backend "s3" {
    key          = "envs/cloud-test/terraform.tfstate"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = module.tags.tags
  }
}
