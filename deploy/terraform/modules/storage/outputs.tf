output "bucket" {
  description = "The snapshot bucket, or null when disabled."
  value       = var.enabled ? aws_s3_bucket.snapshots[0].bucket : null
}
