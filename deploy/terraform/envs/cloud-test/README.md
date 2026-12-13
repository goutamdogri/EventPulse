# cloud-test (Stage 7 step 8a.3)

The burst environment for the load and chaos tests: created for one session, destroyed after it. Every resource
carries `session` and `expires_at` (default now + 8 h); the auto-destroy job of step 8b destroys it once that has
passed.

| Part | Default (`terraform.tfvars`) |
| --- | --- |
| k3s server | 1 x `t3a.medium` on-demand, tainted `CriticalAddonsOnly` (only k3s's add-ons) |
| stateful nodes (`eventpulse.io/capacity=on-demand`) | 3 x `m6a.xlarge` on-demand, one per zone: Kafka, Postgres, Redis, ClickHouse, observability |
| spot nodes (`eventpulse.io/capacity=spot`, tainted) | 3 (up to 8) of `m6a.large`, `m5a.large`, `m6i.large`, `m5.large`, `c6a.xlarge`: the stateless services |
| network | 3 public subnets, no NAT gateway; API from `operator_cidrs`, Envoy :30080 from `edge_cidrs` |
| region | `ap-south-1` |

One command each (`scripts/cloud`, step 8b). The account root ([../account](../account/README.md)) must exist:
create refuses without its budget.

```bash
cp backend.hcl.example backend.hcl && echo 'owner = "<your handle>"' > owner.auto.tfvars   # once
make cloud-up                        # new session, expires_at = now + 8 h (HOURS=...), API open to this machine,
                                     # kubeconfig, every node Ready, helmfile -e cloud-test, smoke, $/hour estimate
make cloud-down                      # helmfile destroy, PVCs + load balancers deleted and waited for,
                                     # terraform destroy, leftover tagged volumes, leak check (fails on any leak)
make cloud-cost-report               # the next day: billed cost by session -> docs/reports/stage-7-cost.md
```

The same from GitHub: the `cloud-env` workflow, action `create` / `destroy` / `leak-check`. Every hour it also
destroys a cloud-test whose `expires_at` has passed, and fails loudly on leaks or orphans.

- Kubeconfig: `~/.kube/eventpulse-cloud-test.yaml`, context `eventpulse-cloud-test` (from SSM).
- Record: `.run/cloud/cloud-test/session.json`.
- To reach the API from another address: `OPERATOR_CIDRS=a.b.c.d/32 make cloud-up`, or
  `scripts/cloud/runner-access.sh open` (and `close`) for a temporary rule.

By hand, without the scripts: `terraform apply -var session=... -var expires_at=... -var operator_cidrs=[...]`. Then
read the kubeconfig with `aws ssm get-parameter --with-decryption --name "$(terraform output -raw kubeconfig_parameter)"`.
Before `terraform destroy`, delete the `ep-data` and `ep-observability` namespaces first: the EBS CSI driver then
deletes the volumes, which otherwise outlive the cluster.

The images are in GHCR: either the packages are public, or a pull secret is needed in `ep-app` (step 8b's
`create.sh`). The CD workflow's cloud-test job reads the kubeconfig from SSM through OIDC (repository variable `AWS_ROLE_ARN`) and
opens itself the API for the job. Without it, it falls back to the environment secret `CLOUD_TEST_KUBECONFIG`
(base64). Either way, put required reviewers on the GitHub environment.
