# Stage 7 step 8a.5: the demo environment (mock AWS provider, real random).
mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = { names = ["ap-south-1a", "ap-south-1b", "ap-south-1c"] }
  }
  mock_data "aws_ssm_parameter" {
    defaults = { value = "ami-0123456789abcdef0", insecure_value = "ami-0123456789abcdef0" }
  }
  mock_resource "aws_ssm_parameter" {
    defaults = { arn = "arn:aws:ssm:ap-south-1:111122223333:parameter/eventpulse/demo/x" }
  }
  mock_resource "aws_instance" {
    defaults = { public_ip = "198.51.100.20", private_ip = "10.42.0.20" }
  }
}

variables {
  owner          = "platform"
  operator_cidrs = ["203.0.113.7/32"]
}

run "always_on_single_node" {
  command = apply
  assert {
    condition     = output.tags.env == "demo" && !contains(keys(output.tags), "expires_at")
    error_message = "the demo is always on: no expiry"
  }
  assert {
    condition     = output.envoy_endpoint == "http://198.51.100.20:30080" && output.kube_context == "eventpulse-demo"
    error_message = "the demo's edge and context"
  }
}
