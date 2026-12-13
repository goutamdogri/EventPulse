# Stage 7 step 8a.5: the standard tag map.
variables {
  env   = "cloud-test"
  owner = "platform"
}

run "standard_keys" {
  command = plan
  variables {
    extra = { purpose = "x", project = "not-eventpulse" }
  }
  assert {
    condition     = alltrue([for k in output.required_keys : contains(keys(output.tags), k)])
    error_message = "a required tag is missing"
  }
  assert {
    condition     = output.tags.project == "eventpulse" && output.tags.managed_by == "terraform" && output.tags.purpose == "x"
    error_message = "extra tags must never override the standard ones"
  }
  assert {
    condition     = !contains(keys(output.tags), "expires_at")
    error_message = "expires_at only when set"
  }
}

run "burst_env_has_session_and_expiry" {
  command = plan
  variables {
    burst      = true
    session    = "s-20261212-1"
    expires_at = "2026-12-12T20:00:00Z"
  }
  assert {
    condition     = output.tags.expires_at == "2026-12-12T20:00:00Z" && output.tags.session == "s-20261212-1"
    error_message = "a burst env carries session and expires_at"
  }
}

run "burst_env_without_expiry_is_refused" {
  command = plan
  variables {
    burst = true
  }
  expect_failures = [terraform_data.burst_guard]
}

run "expires_at_must_be_rfc3339" {
  command = plan
  variables {
    expires_at = "tomorrow"
  }
  expect_failures = [var.expires_at]
}

run "owner_required" {
  command = plan
  variables {
    owner = " "
  }
  expect_failures = [var.owner]
}
