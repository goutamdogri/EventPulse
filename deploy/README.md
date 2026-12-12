# deploy/

Stage 7 (Infrastructure and Operations): everything that packages, deploys and operates EventPulse. Plan:
[docs/plans/stage-7-server-build-plan.md](../docs/plans/stage-7-server-build-plan.md). Design notes:
[docs/design/deployment.md](../docs/design/deployment.md) (RAM budget, ports, later the deployment diagram).

Rule: **one codebase; environments differ only in Helm values files and Terraform**, never in application code or
chart templates. Compose (`infra/compose/`, `make up`) stays the developer loop and runs the Stage 0-6 suites.

Tool versions are pinned in the repo-root `mise.toml` (checksums in `mise.lock`): `make tools-install`, `make tools-check`.

| Path | What | Step |
| --- | --- | --- |
| `docker/` | `Dockerfile.node` (every Node service and job tool), `images.json` (the images, entries, size budgets, smoke starts), `Dockerfile.envoy` (5) | 1a, 5 |
| `compose/` | `docker-compose.apps.yml` + `apps-env.sh`: the services as containers against the compose data plane (`make apps-up-containers`) | 1a |
| `k3d/` | local cluster config (nodes, registry, port mappings) | 3a |
| `helm/` | `ep-service` library chart, one chart per service, `ep-jobs`, `ep-data`, `ep-observability`, values per environment | 3a, 3b |
| `helmfile.yaml.gotmpl` | every release, in order, per environment (`local`, `ci`, `cloud-test`, `demo`) | 3b |
| `observability/` | `slo.yaml` (SLOs), `rules/` (every alert and recording rule, compose and k8s), `tests/` (promtool), `alertmanager/config.yml`, dashboards, the OTel Collector, Tempo, Loki and Alloy configs | 2b-4b |
| `envoy/` | the Envoy config | 5 |
| `terraform/` | state bootstrap, modules (network, cluster, nodes, storage, budget, tags), envs (`cloud-test`, `demo`, `account`) | 8a, 8b |

Local and k3d cannot both run at once on the 15 GB laptop (see the RAM budget).
