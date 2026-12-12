# demo (Stage 7 step 8a.3)

The always-on demo. **One** on-demand instance (`t3a.large`, 8 GiB) runs the k3s server and every workload at
`values-demo.yaml` sizes, in one zone. There are no agents and no spot nodes: a demo that loses its only node to a
spot reclaim is down. It is not a burst environment, so it has no `expires_at`; the account budget ([../account](../account/README.md)) caps it.

`make cloud-up CLOUD_ENV=demo` / `make cloud-down CLOUD_ENV=demo` do the steps below (and the leak check) in one command each;
the demo is never auto-destroyed.

```bash
cd deploy/terraform/envs/demo
cp backend.hcl.example backend.hcl && echo 'owner = "<your handle>"' > owner.auto.tfvars
terraform init -backend-config=backend.hcl
terraform apply -var "operator_cidrs=[\"$(curl -s https://checkip.amazonaws.com)/32\"]" \
  -var 'edge_cidrs=["0.0.0.0/0"]'                             # a public demo; omit to keep it to your address
aws ssm get-parameter --with-decryption --name "$(terraform output -raw kubeconfig_parameter)" \
  --query Parameter.Value --output text > ~/.kube/eventpulse-demo.yaml
EP_IMAGE_TAG=sha-<12 hex> helmfile -f ../../../helmfile.yaml.gotmpl -e demo --kube-context eventpulse-demo apply
terraform output envoy_endpoint                              # the demo's edge
```

8 GiB is the smallest size that fits on paper (3 small Kafka brokers, Postgres without a replica, one ClickHouse,
Prometheus, Grafana, Tempo, 10 services). If pods stay `Pending` on the first apply, set
`instance_type = "t3a.xlarge"`. The edge address is the instance's public IP, which changes if the instance is
replaced (ADR 0033: no Elastic IP or load balancer yet).
