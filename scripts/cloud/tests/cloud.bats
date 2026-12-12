#!/usr/bin/env bats
# Stage 7 step 8b.3: the lifecycle scripts against fake aws / terraform / kubectl / helmfile (tests/fakes): no cloud
# account, nothing created. bats scripts/cloud/tests (make cloud-scripts-test).

setup() {
  ROOT=$(cd "$BATS_TEST_DIRNAME/../../.." && pwd)
  export FAKE=$BATS_TEST_TMPDIR/fake
  mkdir -p "$FAKE/aws"
  : >"$FAKE/calls.log"
  export CLOUD_FAKE_BIN=$BATS_TEST_DIRNAME/fakes
  export CLOUD_RUN_DIR=$BATS_TEST_TMPDIR/run COST_DIR=$BATS_TEST_TMPDIR/cost COST_REPORT_MD=$BATS_TEST_TMPDIR/stage-7-cost.md
  export CLOUD_KUBECONFIG=$BATS_TEST_TMPDIR/kube/config.yaml
  export TF_STATE_BUCKET=test-bucket AWS_REGION=ap-south-1 CLOUD_ENV=cloud-test
  export AUTO_APPROVE=1 RETRIES=0 WAIT_S=0 OPERATOR_CIDRS=203.0.113.7/32 OWNER=tester
  echo 123456789012 >"$FAKE/aws/sts_get-caller-identity.query"
  echo '{"Account":"123456789012"}' >"$FAKE/aws/sts_get-caller-identity"
  echo '{"Budget":{"BudgetName":"eventpulse-monthly"}}' >"$FAKE/aws/budgets_describe-budget"
}

aws_answer() { printf '%s' "$2" >"$FAKE/aws/$1"; }
up_state() {
  printf 'module.network.aws_vpc.this\nmodule.cluster.aws_instance.server\n' >"$FAKE/tf_state"
  cat >"$FAKE/tf_outputs.json" <<'JSON'
{"session":{"value":"s20261212-0900"},"expires_at":{"value":"2026-12-12T17:00:00Z"},
 "kubeconfig_parameter":{"value":"/eventpulse/cloud-test/kubeconfig"},"expected_nodes":{"value":2},
 "envoy_endpoint":{"value":"http://198.51.100.10:30080"},
 "sizing":{"value":{"groups":[{"name":"server","capacity":"on-demand","instance_types":["t3a.medium"],"count":1,"root_volume_gb":30},
                              {"name":"spot","capacity":"spot","instance_types":["m6a.large","m5.large"],"count":1,"root_volume_gb":30}]}}}
JSON
}
calls() { cat "$FAKE/calls.log"; }

# ---- leak check ---------------------------------------------------------------------------------------------------
@test "leak check: a clean account passes and writes a clean report" {
  run "$ROOT/scripts/cloud/leak-check.sh"
  [ "$status" -eq 0 ]
  [[ $output == *CLEAN* ]]
  jq -e '.clean == true and (.findings | length == 0) and .env == "cloud-test"' "$COST_DIR"/leak-check-*.json
}

@test "leak check: finds a planted EBS volume and fails" {
  aws_answer ec2_describe-volumes '{"Volumes":[{"VolumeId":"vol-0leak","Size":20,"Tags":[{"Key":"project","Value":"eventpulse"},{"Key":"env","Value":"cloud-test"}]}]}'
  run "$ROOT/scripts/cloud/leak-check.sh"
  [ "$status" -eq 1 ]
  [[ $output == *vol-0leak* ]]
  jq -e '.clean == false and any(.findings[]; .type == "ebs-volume" and .id == "vol-0leak")' "$COST_DIR"/leak-check-*.json
}

@test "leak check: a volume of another project is not ours" {
  aws_answer ec2_describe-volumes '{"Volumes":[{"VolumeId":"vol-0other","Size":8,"Tags":[{"Key":"project","Value":"something-else"}]}]}'
  run "$ROOT/scripts/cloud/leak-check.sh"
  [ "$status" -eq 0 ]
}

@test "leak check: a tagged resource AWS says is gone is not a leak; one it cannot check is" {
  aws_answer resourcegroupstaggingapi_get-resources '{"ResourceTagMappingList":[
    {"ResourceARN":"arn:aws:ec2:ap-south-1:123456789012:instance/i-0gone"},
    {"ResourceARN":"arn:aws:ec2:ap-south-1:123456789012:security-group/sg-0denied"}]}'
  aws_answer ec2_describe-instances ''; echo 255 >"$FAKE/aws/ec2_describe-instances.rc"
  echo 'An error occurred (InvalidInstanceID.NotFound)' >"$FAKE/aws/ec2_describe-instances.err"
  aws_answer ec2_describe-security-groups ''; echo 255 >"$FAKE/aws/ec2_describe-security-groups.rc"
  echo 'An error occurred (UnauthorizedOperation)' >"$FAKE/aws/ec2_describe-security-groups.err"
  run "$ROOT/scripts/cloud/leak-check.sh"
  [ "$status" -eq 1 ]
  [[ $output != *i-0gone* ]]
  [[ $output == *sg-0denied* ]]
}

@test "leak check: the committed report never carries the account id" {
  aws_answer iam_list-roles '{"Roles":[{"RoleName":"eventpulse-cloud-test-server","Arn":"arn:aws:iam::123456789012:role/eventpulse-cloud-test-server"}]}'
  run "$ROOT/scripts/cloud/leak-check.sh"
  [ "$status" -eq 1 ]
  ! grep -q 123456789012 "$COST_DIR"/leak-check-*.json
  grep -q '<account>' "$COST_DIR"/leak-check-*.json
}

@test "leak check: no credentials is not 'clean'" {
  echo 255 >"$FAKE/aws/sts_get-caller-identity.rc"
  run "$ROOT/scripts/cloud/leak-check.sh"
  [ "$status" -eq 2 ]
}

# ---- destroy ------------------------------------------------------------------------------------------------------
@test "destroy: cleans the cluster, destroys, ends with a clean leak check" {
  up_state; touch "$FAKE/kube_ready"; mkdir -p "$(dirname "$CLOUD_KUBECONFIG")"; echo kubeconfig >"$CLOUD_KUBECONFIG"
  run "$ROOT/scripts/cloud/destroy.sh"
  [ "$status" -eq 0 ]
  [[ $output == *"leak check clean"* ]]
  calls | grep -q 'helmfile .* destroy'
  calls | grep -q 'kubectl .* delete pvc --all -A'
  calls | grep -q 'terraform destroy .*-var session=s20261212-0900'
  # the order: cluster cleanup before terraform destroy, leak check last
  [ "$(calls | grep -n 'delete pvc' | cut -d: -f1)" -lt "$(calls | grep -n 'terraform destroy' | cut -d: -f1)" ]
  [ "$(calls | grep -n 'terraform destroy' | cut -d: -f1)" -lt "$(calls | grep -n 'resourcegroupstaggingapi' | cut -d: -f1)" ]
}

@test "destroy: refuses to finish green when the leak check finds something" {
  up_state; touch "$FAKE/kube_ready"; mkdir -p "$(dirname "$CLOUD_KUBECONFIG")"; echo kubeconfig >"$CLOUD_KUBECONFIG"
  mkdir -p "$CLOUD_RUN_DIR"; echo '{"session":"s20261212-0900","created_at":"2026-12-12T09:00:00Z"}' >"$CLOUD_RUN_DIR/session.json"
  aws_answer ec2_describe-addresses '{"Addresses":[{"AllocationId":"eipalloc-0leak","Tags":[]}]}'
  run "$ROOT/scripts/cloud/destroy.sh"
  [ "$status" -ne 0 ]
  [[ $output == *LEAKED* ]]
  jq -e '.status == "leaks" and .leak_check == "leaks"' "$CLOUD_RUN_DIR/session.json"
}

@test "destroy: an unreachable cluster still deletes only this session's tagged volumes" {
  up_state
  aws_answer ec2_describe-volumes.query '["vol-0csi"]'
  run "$ROOT/scripts/cloud/destroy.sh"
  calls | grep -q 'aws ec2 describe-volumes --filters Name=status,Values=available Name=tag:project,Values=eventpulse Name=tag:env,Values=cloud-test Name=tag:session,Values=s20261212-0900'
  calls | grep -q 'aws ec2 delete-volume --volume-id vol-0csi'
  ! calls | grep -q 'helmfile .* destroy'
}

@test "destroy: a failed terraform destroy is never success" {
  up_state; echo 1 >"$FAKE/tf_destroy.rc"
  SKIP_CLUSTER_CLEANUP=1 run "$ROOT/scripts/cloud/destroy.sh"
  [ "$status" -ne 0 ]
  [ "$(calls | grep -c 'terraform destroy')" -eq 2 ]
}

# ---- create -------------------------------------------------------------------------------------------------------
@test "create: refuses without the account budget, before touching Terraform" {
  echo 254 >"$FAKE/aws/budgets_describe-budget.rc"
  SKIP_DEPLOY=1 run "$ROOT/scripts/cloud/create.sh"
  [ "$status" -ne 0 ]
  [[ $output == *"budget"* ]]
  ! calls | grep -q '^terraform'
}

@test "create: refuses when the environment already exists" {
  up_state
  SKIP_DEPLOY=1 run "$ROOT/scripts/cloud/create.sh"
  [ "$status" -ne 0 ]
  [[ $output == *"already exists"* ]]
  ! calls | grep -q 'terraform apply'
}

@test "create: applies with a session, an expiry and this machine's address; records the session" {
  printf 'node-a Ready\nnode-b Ready\n' >"$FAKE/kube_nodes"
  # outputs appear once applied
  up_state; : >"$FAKE/tf_state"
  echo 'apiVersion: v1' >"$FAKE/aws/ssm_get-parameter.query"
  aws_answer pricing_get-products '{"PriceList":["{\"terms\":{\"OnDemand\":{\"a\":{\"priceDimensions\":{\"b\":{\"pricePerUnit\":{\"USD\":\"0.05\"}}}}}}}"]}'
  aws_answer ec2_describe-spot-price-history '{"SpotPriceHistory":[{"InstanceType":"m6a.large","SpotPrice":"0.03"},{"InstanceType":"m6a.large","SpotPrice":"0.02"},{"InstanceType":"m5.large","SpotPrice":"0.04"}]}'
  SKIP_DEPLOY=1 SESSION=s-test HOURS=4 run "$ROOT/scripts/cloud/create.sh"
  [ "$status" -eq 0 ]
  calls | grep -q 'terraform apply .*-var session=s-test -var expires_at=20[0-9-]*T[0-9:]*Z -var operator_cidrs=\["203.0.113.7/32"\] -var region=ap-south-1 -var owner=tester'
  jq -e '.session == "s-test" and .status == "up" and (.estimate.hourly_usd > 0)' "$CLOUD_RUN_DIR/session.json"
  [ "$(stat -c %a "$CLOUD_KUBECONFIG")" = 600 ]
  # expiry = now + HOURS
  exp=$(jq -r .expires_at "$CLOUD_RUN_DIR/session.json")
  d=$(( $(date -d "$exp" +%s) - $(date +%s) )); [ "$d" -gt 14000 ] && [ "$d" -le 14400 ]
}

@test "create: passes OPERATOR_CIDRS through unchanged (the /0 guard is the network module's validation, tested there)" {
  OPERATOR_CIDRS=0.0.0.0/0 SKIP_DEPLOY=1 SESSION=x run "$ROOT/scripts/cloud/create.sh"
  calls | grep -q 'operator_cidrs=\["0.0.0.0/0"\]'
}

# ---- cost report --------------------------------------------------------------------------------------------------
@test "cost report: sums Cost Explorer by service, writes the JSON and one row per session" {
  mkdir -p "$CLOUD_RUN_DIR"
  echo '{"session":"s1","created_at":"2026-12-10T09:00:00Z","destroyed_at":"2026-12-10T13:00:00Z","leak_check":"clean","estimate":{"hourly_usd":1.1}}' >"$CLOUD_RUN_DIR/session.json"
  aws_answer ce_get-cost-and-usage '{"ResultsByTime":[{"Groups":[
    {"Keys":["Amazon Elastic Compute Cloud - Compute"],"Metrics":{"UnblendedCost":{"Amount":"3.50"}}},
    {"Keys":["EC2 - Other"],"Metrics":{"UnblendedCost":{"Amount":"0.70"}}}]},
    {"Groups":[{"Keys":["EC2 - Other"],"Metrics":{"UnblendedCost":{"Amount":"0.10"}}}]}]}'
  run "$ROOT/scripts/cloud/cost-report.sh"
  [ "$status" -eq 0 ]
  jq -e '.cost_usd == 4.3 and .hours == 4 and .usd_per_hour == 1.075 and .leak_check == "clean"' "$COST_DIR/session-s1.json"
  calls | grep -q 'Start=2026-12-10,End=2026-12-11'
  grep -q '^| s1 | cloud-test | 2026-12-10T09:00:00Z | 4 | 4.3 | 1.075 | 1.1 | clean |$' "$COST_REPORT_MD"
  run "$ROOT/scripts/cloud/cost-report.sh"
  [ "$(grep -c '^| s1 |' "$COST_REPORT_MD")" -eq 1 ]
}

# ---- runner access ------------------------------------------------------------------------------------------------
@test "runner access: opens 6443 and 30080 to this runner only, tagged with the run" {
  echo '"sg-0nodes"' >"$FAKE/aws/ec2_describe-security-groups.query"
  echo 198.51.100.77 >"$FAKE/curl.out"
  RUN_ID=42 run "$ROOT/scripts/cloud/runner-access.sh" open
  [ "$status" -eq 0 ]
  line=$(calls | grep 'authorize-security-group-ingress')
  [[ $line == *"--group-id sg-0nodes"* ]]
  [[ $line == *'"FromPort":6443'* && $line == *'"FromPort":30080'* && $line == *'"CidrIp":"198.51.100.77/32"'* ]]
  [[ $line == *"Key=eventpulse:runner,Value=42"* ]]
  ! [[ $line == *"0.0.0.0/0"* ]]
}

@test "runner access: close revokes only the rules of this run" {
  echo '"sg-0nodes"' >"$FAKE/aws/ec2_describe-security-groups.query"
  echo '["sgr-0a","sgr-0b"]' >"$FAKE/aws/ec2_describe-security-group-rules.query"
  RUN_ID=42 run "$ROOT/scripts/cloud/runner-access.sh" close
  [ "$status" -eq 0 ]
  calls | grep -q 'describe-security-group-rules .*Name=tag:eventpulse:runner,Values=42'
  calls | grep -q 'revoke-security-group-ingress --group-id sg-0nodes --security-group-rule-ids sgr-0a sgr-0b'
}

@test "runner access: close with nothing up is a no-op, not an error" {
  RUN_ID=42 run "$ROOT/scripts/cloud/runner-access.sh" close
  [ "$status" -eq 0 ]
  ! calls | grep -q revoke
}

# ---- auto-destroy -------------------------------------------------------------------------------------------------
@test "auto-destroy: before expires_at nothing happens" {
  up_state
  NOW=2026-12-12T16:00:00Z SKIP_CLUSTER_CLEANUP=1 run "$ROOT/scripts/cloud/auto-destroy.sh"
  [ "$status" -eq 0 ]
  [[ $output == *"60 min left"* ]]
  ! calls | grep -q 'terraform destroy'
}

@test "auto-destroy: past expires_at the environment is destroyed and leak-checked" {
  up_state
  NOW=2026-12-12T17:05:00Z SKIP_CLUSTER_CLEANUP=1 run "$ROOT/scripts/cloud/auto-destroy.sh"
  [ "$status" -eq 0 ]
  [[ $output == *"has passed"* ]]
  calls | grep -q 'terraform destroy'
  calls | grep -q resourcegroupstaggingapi
}

@test "auto-destroy: an expired instance tag wins over a state that says otherwise" {
  up_state
  aws_answer ec2_describe-instances '{"Reservations":[{"Instances":[{"InstanceId":"i-0old","Tags":[{"Key":"expires_at","Value":"2026-12-12T10:00:00Z"}]}]}]}'
  NOW=2026-12-12T12:00:00Z SKIP_CLUSTER_CLEANUP=1 run "$ROOT/scripts/cloud/auto-destroy.sh"
  [[ $output == *"i-0old expired"* ]]
  calls | grep -q 'terraform destroy'
}

@test "auto-destroy: orphans with an empty state fail the run (the leak check lists them)" {
  aws_answer ec2_describe-instances '{"Reservations":[{"Instances":[{"InstanceId":"i-0orphan","State":{"Name":"running"},"Tags":[{"Key":"expires_at","Value":"2026-12-12T10:00:00Z"}]}]}]}'
  aws_answer resourcegroupstaggingapi_get-resources '{"ResourceTagMappingList":[{"ResourceARN":"arn:aws:ec2:ap-south-1:123456789012:instance/i-0orphan"}]}'
  NOW=2026-12-12T12:00:00Z run "$ROOT/scripts/cloud/auto-destroy.sh"
  [ "$status" -ne 0 ]
  [[ $output == *orphans* && $output == *i-0orphan* ]]
}

@test "auto-destroy: the demo is never auto-destroyed" {
  CLOUD_ENV=demo run "$ROOT/scripts/cloud/auto-destroy.sh"
  [ "$status" -eq 0 ]
  ! calls | grep -q terraform
}
