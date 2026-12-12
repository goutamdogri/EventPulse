# Stage 7 step 8a.5: the cloud-test environment end to end through its modules (mock AWS provider, real random).
mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = { names = ["ap-south-1a", "ap-south-1b", "ap-south-1c"] }
  }
  mock_data "aws_ssm_parameter" {
    defaults = { value = "ami-0123456789abcdef0", insecure_value = "ami-0123456789abcdef0" }
  }
  mock_resource "aws_ssm_parameter" {
    defaults = { arn = "arn:aws:ssm:ap-south-1:111122223333:parameter/eventpulse/cloud-test/x" }
  }
  mock_resource "aws_instance" {
    defaults = { public_ip = "198.51.100.10", private_ip = "10.42.0.10" }
  }
}

variables {
  owner          = "platform"
  session        = "s-test"
  expires_at     = "2026-12-12T20:00:00Z"
  operator_cidrs = ["203.0.113.7/32"]
}

run "plan_with_the_committed_sizes" {
  command = apply
  assert {
    condition     = output.tags.env == "cloud-test" && output.tags.expires_at == "2026-12-12T20:00:00Z" && output.tags.session == "s-test"
    error_message = "a burst env carries its session and expiry on every resource"
  }
  assert {
    condition     = output.envoy_endpoint == "http://198.51.100.10:30080" && output.kube_context == "eventpulse-cloud-test"
    error_message = "the edge endpoint and the kube context deploy.yml expects"
  }
  assert {
    condition     = module.spot.capacity == "spot" && module.stateful.capacity == "on-demand"
    error_message = "spot for the stateless services, on-demand for the data plane"
  }
  assert {
    condition     = output.kubeconfig_parameter == "/eventpulse/cloud-test/kubeconfig"
    error_message = "the kubeconfig parameter scripts/cloud/create.sh reads"
  }
  assert {
    condition     = output.snapshot_bucket == null
    error_message = "no snapshot bucket by default"
  }
}
