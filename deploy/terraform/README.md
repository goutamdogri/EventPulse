# Terraform: the cloud environments (Stage 7, S7-F3)

Terraform creates and destroys the AWS environments EventPulse runs in outside the laptop. The charts are the same
as local k3d; only `deploy/helm/environments/<env>/` and this directory differ. Why AWS, k3s on EC2, spot, no NAT
gateway and a NodePort edge: [ADR 0033](../../docs/adr/0033-cloud-and-cluster-choice.md).

```
bootstrap/           the S3 state bucket (versioned, encrypted, TLS only), applied once by hand
modules/
  tags/              the standard tag map: project, env, owner, managed_by (+ session, expires_at for burst envs)
  network/           VPC, a public subnet per zone, internet gateway, NO NAT gateway, one security group
  cluster/           the k3s server, join token + kubeconfig in SSM, IAM, EBS CSI driver, ebs-gp3, spot termination handler
  nodes/             one Auto Scaling group of k3s agents: spot (tainted) or on-demand (the data plane)
  storage/           an optional snapshot bucket (3-day expiry)
  budget/            the budget ($10 / $25 / $50 alerts, $60 hard cap: deny new instances + stop tagged ones)
envs/
  account/           always on: the budget and the GitHub OIDC roles (applied once, never destroyed with an env)
  cloud-test/        the burst environment for load and chaos tests (expires_at = now + 8 h)
  demo/              the always-on one-node demo
```

## Order

1. **State bucket, once per AWS account:** [bootstrap/README.md](bootstrap/README.md).
2. **The budget and the GitHub roles, once:** [envs/account/README.md](envs/account/README.md).
3. **A session:** `make cloud-up`, then the tests, then `make cloud-down` (it ends in the leak check), and the next
   day `make cloud-cost-report`. Or the `cloud-env` workflow (create / destroy / leak-check), which also destroys a
   forgotten cloud-test every hour once it is past `expires_at`. Details:
   [envs/cloud-test/README.md](envs/cloud-test/README.md), [envs/demo/README.md](envs/demo/README.md).

## Rules

- **Every resource carries the standard tags.** The provider's `default_tags` and an explicit `tags` on every
  resource set them. The EBS CSI driver adds them to every volume it creates; Terraform never sees those, but the
  leak check finds them. The tests fail when a resource is missing one.
- **No secret in the repository or in user data.** The join token and the kubeconfig are SSM SecureStrings. State is
  in the private, encrypted bucket. `backend.hcl` (account-specific) and `*.auto.tfvars` (the operator's values) are
  gitignored.
- **Never open the Kubernetes API to the internet.** `operator_cidrs` refuses `/0`.
- **Versions are pinned:** Terraform >= 1.10 (`mise.toml`: 1.13.3), the AWS provider `~> 6.0` (lock files committed
  for the roots), k3s `v1.37.2+k3s1` like local k3d.

## Checks without a cloud account

`make terraform-check` is the CI job `terraform`. It runs:

- `terraform fmt -check`;
- `init -backend=false` + `validate` in every root and module;
- `tflint` with the AWS ruleset (`.tflint.hcl`);
- `terraform test` in every directory with `tests/` (a mock AWS provider: nothing is created and no credentials are
  needed);
- `trivy config` (no CRITICAL finding);
- a policy grep: no NAT gateway and no EKS cluster;
- the budget cap Lambda's unit tests and the `scripts/cloud` bats tests (a fake AWS CLI).

What the tests prove: tags on every taggable resource, no NAT gateway, spot for the stateless agents with capacity
rebalancing, on-demand and untainted nodes for the data plane, the API never open to `0.0.0.0/0`, `expires_at` on
burst environments, IMDSv2 and encrypted volumes everywhere, least-privilege instance roles, and no token in user
data. The budget tests prove alerts at exactly $10 / $25 / $50, the cap action on the deploy role, and a Lambda that
can only stop or scale down resources tagged `project=eventpulse`. The script tests prove that the leak check finds a
planted volume, that destroy never ends green with a leak, that create refuses without the budget, and that
auto-destroy fires only past `expires_at`.

`terraform plan` / `apply` against AWS need credentials and are deferred to the cloud session (plan Appendix A).
