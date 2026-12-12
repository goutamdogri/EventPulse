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

Usually created through `scripts/cloud/create.sh` (step 8b), which sets the variables below, applies, fetches the
kubeconfig and deploys the charts. By hand:

```bash
cd deploy/terraform/envs/cloud-test
cp backend.hcl.example backend.hcl                           # values from bootstrap: terraform output backend_hcl
echo 'owner = "<your handle>"' > owner.auto.tfvars
terraform init -backend-config=backend.hcl
terraform apply \
  -var "session=$(date -u +s%Y%m%d-%H%M)" \
  -var "expires_at=$(date -u -d +8hours +%Y-%m-%dT%H:%M:%SZ)" \
  -var "operator_cidrs=[\"$(curl -s https://checkip.amazonaws.com)/32\"]"

# the kubeconfig: written by the server once k3s is up (a few minutes; "pending" before that)
aws ssm get-parameter --with-decryption --name "$(terraform output -raw kubeconfig_parameter)" \
  --query Parameter.Value --output text > ~/.kube/eventpulse-cloud-test.yaml
KUBECONFIG=~/.kube/eventpulse-cloud-test.yaml kubectl --context eventpulse-cloud-test get nodes -L eventpulse.io/capacity,topology.kubernetes.io/zone

# the system: the same charts as local
EP_IMAGE_TAG=sha-<12 hex> helmfile -f ../../../helmfile.yaml.gotmpl -e cloud-test --kube-context eventpulse-cloud-test apply
```

Destroy: delete the `ep-data` and `ep-observability` namespaces first, so the EBS CSI driver deletes the volumes
(otherwise they outlive the cluster; the tags let step 8b's leak check find them). Then `terraform destroy` with the
same variables.

The images are in GHCR: either the packages are public, or a pull secret is needed in `ep-app` (step 8b's
`create.sh`). The CD workflow's cloud-test job needs the kubeconfig as the environment secret `CLOUD_TEST_KUBECONFIG`
(base64), plus required reviewers on the GitHub environment.
