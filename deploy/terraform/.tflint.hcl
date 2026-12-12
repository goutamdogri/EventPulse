# Stage 7 step 8a: tflint for every root and module (make terraform-check runs it with --recursive).
config {
  call_module_type = "local"
}

plugin "terraform" {
  enabled = true
  preset  = "recommended"
}

plugin "aws" {
  enabled = true
  version = "0.50.0"
  source  = "github.com/terraform-linters/tflint-ruleset-aws"
}

# tags: every taggable resource must set them (the modules pass var.tags explicitly; default_tags is the safety net)
rule "aws_resource_missing_tags" {
  enabled = true
  tags    = ["project", "env", "owner", "managed_by"]
}
