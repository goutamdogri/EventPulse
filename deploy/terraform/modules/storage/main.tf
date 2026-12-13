# Stage 7 step 8a.2 (S7-F3): an optional bucket for ClickHouse / Postgres snapshots of a test environment (off by
# default). Private, encrypted, TLS only, everything expires after expire_days, and force_destroy: destroying the
# environment must never fail on (or leave behind) a bucket with objects in it.
data "aws_caller_identity" "current" {
  count = var.enabled ? 1 : 0
}

resource "aws_s3_bucket" "snapshots" {
  count         = var.enabled ? 1 : 0
  bucket        = "${var.name}-snapshots-${data.aws_caller_identity.current[0].account_id}"
  force_destroy = true
  tags          = var.tags
}

#trivy:ignore:AVD-AWS-0132 SSE-S3 on purpose: no KMS key to pay for or lose; private, TLS-only bucket (ADR 0033)
resource "aws_s3_bucket_server_side_encryption_configuration" "snapshots" {
  count  = var.enabled ? 1 : 0
  bucket = aws_s3_bucket.snapshots[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "snapshots" {
  count                   = var.enabled ? 1 : 0
  bucket                  = aws_s3_bucket.snapshots[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "snapshots" {
  count  = var.enabled ? 1 : 0
  bucket = aws_s3_bucket.snapshots[0].id
  versioning_configuration {
    # snapshots expire after days anyway; versions would only keep deleted ones longer
    status = "Suspended"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "snapshots" {
  count  = var.enabled ? 1 : 0
  bucket = aws_s3_bucket.snapshots[0].id
  rule {
    id     = "expire-snapshots"
    status = "Enabled"
    filter {}
    expiration {
      days = var.expire_days
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_s3_bucket_policy" "snapshots" {
  count  = var.enabled ? 1 : 0
  bucket = aws_s3_bucket.snapshots[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "TLSOnly"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.snapshots[0].arn, "${aws_s3_bucket.snapshots[0].arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
  depends_on = [aws_s3_bucket_public_access_block.snapshots]
}
