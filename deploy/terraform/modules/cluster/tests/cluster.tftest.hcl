# Stage 7 step 8a.5: the k3s server. Mock AWS provider.
mock_provider "aws" {
  mock_data "aws_ssm_parameter" {
    defaults = { value = "ami-0123456789abcdef0", insecure_value = "ami-0123456789abcdef0" }
  }
  mock_resource "aws_ssm_parameter" {
    defaults = { arn = "arn:aws:ssm:ap-south-1:111122223333:parameter/eventpulse/test/x" }
  }
}

variables {
  name              = "eventpulse-test"
  env               = "test"
  region            = "ap-south-1"
  tags              = { project = "eventpulse", env = "test", owner = "platform", managed_by = "terraform", expires_at = "2026-12-12T20:00:00Z" }
  subnet_id         = "subnet-0123"
  security_group_id = "sg-0123"
  kube_context      = "eventpulse-test"
}

run "server_hardened_and_tagged" {
  command = apply
  assert {
    condition     = aws_instance.server.metadata_options[0].http_tokens == "required" && aws_instance.server.root_block_device[0].encrypted
    error_message = "IMDSv2 only and an encrypted root volume"
  }
  assert {
    condition = alltrue([for t in [aws_instance.server.tags, aws_instance.server.root_block_device[0].tags, aws_ssm_parameter.token.tags,
      aws_ssm_parameter.kubeconfig.tags, aws_iam_role.server.tags, aws_iam_role.agent.tags, aws_iam_instance_profile.server.tags,
    aws_iam_instance_profile.agent.tags] : alltrue([for k in ["project", "env", "owner", "managed_by", "expires_at"] : contains(keys(t), k)])])
    error_message = "a cluster resource is missing a standard tag"
  }
  assert {
    condition     = aws_ssm_parameter.token.type == "SecureString" && aws_ssm_parameter.kubeconfig.type == "SecureString"
    error_message = "the token and the kubeconfig are secrets"
  }
}

run "least_privilege" {
  command = apply
  assert {
    condition = alltrue([for st in jsondecode(aws_iam_role_policy.server.policy).Statement :
    !contains(flatten([st.Action]), "*") && st.Resource != "*" && length(st.Action) == 1])
    error_message = "the server may only read the token and write its kubeconfig parameter"
  }
  assert {
    condition     = [for st in jsondecode(aws_iam_role_policy.agent.policy).Statement : st.Action] == [["ssm:GetParameter"]]
    error_message = "agents may only read the token"
  }
}

run "addons_tag_every_volume" {
  command = apply
  assert {
    condition = anytrue([for d in [for m in split("\n---\n", output.manifests) : yamldecode(m)] :
      d.kind == "HelmChart" && d.metadata.name == "aws-ebs-csi-driver" &&
    try(yamldecode(d.spec.valuesContent).controller.extraVolumeTags.expires_at, "") == "2026-12-12T20:00:00Z"])
    error_message = "the EBS CSI driver must tag every volume it creates with the standard tags (leak check, step 8b)"
  }
  assert {
    condition = anytrue([for d in [for m in split("\n---\n", output.manifests) : yamldecode(m)] :
    d.kind == "StorageClass" && d.metadata.name == "ebs-gp3" && d.parameters.encrypted == "true" && d.volumeBindingMode == "WaitForFirstConsumer"])
    error_message = "the encrypted ebs-gp3 StorageClass the cloud values use"
  }
  assert {
    condition     = anytrue([for m in split("\n---\n", output.manifests) : yamldecode(m).metadata.name == "aws-node-termination-handler"])
    error_message = "the spot termination handler"
  }
}

run "dedicated_server_is_tainted" {
  command = apply
  assert {
    condition     = strcontains(output.server_script, "CriticalAddonsOnly=true:NoExecute") && strcontains(output.server_script, "v1.37.2+k3s1")
    error_message = "a dedicated server runs only k3s's add-ons; k3s pinned"
  }
  assert {
    condition     = !strcontains(output.server_script, random_password.token.result)
    error_message = "the join token must never be in user data"
  }
}

run "one_node_cluster_runs_workloads" {
  command = apply
  variables {
    server_runs_workloads    = true
    spot_termination_handler = false
  }
  assert {
    condition     = !strcontains(output.server_script, "CriticalAddonsOnly") && length(split("\n---\n", output.manifests)) == 2
    error_message = "demo: no taint, no termination handler"
  }
}
