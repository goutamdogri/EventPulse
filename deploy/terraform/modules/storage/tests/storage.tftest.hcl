# Stage 7 step 8a.5: the optional snapshot bucket. Mock AWS provider.
mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "111122223333" }
  }
}

variables {
  name = "eventpulse-test"
  tags = { project = "eventpulse", env = "test", owner = "platform", managed_by = "terraform" }
}

run "off_by_default" {
  command = apply
  assert {
    condition     = length(aws_s3_bucket.snapshots) == 0 && output.bucket == null
    error_message = "no bucket unless enabled"
  }
}

run "enabled" {
  command = apply
  variables {
    enabled = true
  }
  assert {
    condition     = aws_s3_bucket.snapshots[0].force_destroy && aws_s3_bucket.snapshots[0].bucket == "eventpulse-test-snapshots-111122223333"
    error_message = "destroying the env must not fail on a bucket with objects"
  }
  assert {
    condition     = aws_s3_bucket_lifecycle_configuration.snapshots[0].rule[0].expiration[0].days == 3
    error_message = "snapshots expire after 3 days"
  }
  assert {
    condition     = aws_s3_bucket_public_access_block.snapshots[0].block_public_acls && aws_s3_bucket_public_access_block.snapshots[0].restrict_public_buckets
    error_message = "never public"
  }
  assert {
    condition     = alltrue([for k in ["project", "env", "owner", "managed_by"] : contains(keys(aws_s3_bucket.snapshots[0].tags), k)])
    error_message = "tagged"
  }
}
