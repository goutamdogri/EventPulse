output "bucket" {
  description = "The state bucket: put it in envs/<env>/backend.hcl (bucket = ...)."
  value       = aws_s3_bucket.state.bucket
}

output "backend_hcl" {
  description = "The backend settings every environment needs (envs/<env>/backend.hcl)."
  value       = "bucket = \"${aws_s3_bucket.state.bucket}\"\nregion = \"${var.region}\"\n"
}
