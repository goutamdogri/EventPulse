#!/usr/bin/env python3
"""Stage 7 dashboards (step 2c, S7-F8): written as data here, rendered to <name>.json next to this file.

    python3 deploy/observability/dashboards/stage-7/generate.py

Compose provisions this folder (infra/compose/grafana/provisioning/dashboards: provider "stage-7"); Kubernetes loads
the same JSONs as ConfigMaps through Grafana's dashboard sidecar (ep-observability chart, step 3a).

Same rendering conventions as Stages 5-6 (Grafana 13, schemaVersion 39, datasource uid "prometheus"), plus:
  - template variables ($service, $group) where a dashboard is per service or per consumer group
  - a panel whose data cannot exist yet says so: "expect": "k8s" (Kubernetes-only metrics: cAdvisor,
    kube-state-metrics, KEDA, HPA), "step-4a" / "step-5" / "step-6b" (skeletons until that step), or "notifier" (the
    notifier runs only when configured). tests/observability/dashboards.int-spec.ts checks every other panel returns
    data against a running stack, and that each skipped one gives a reason.
"""
import json
from pathlib import Path

HERE = Path(__file__).parent
DS = {"type": "prometheus", "uid": "prometheus"}
SKIP_REASONS = {"k8s", "step-4a", "step-5", "step-6b", "step-7b", "notifier"}


def q(expr, legend=""):
    return {"expr": expr, "legend": legend}


def pq(quantile, metric, by, sel="", rng="1m"):
    return f"histogram_quantile({quantile}, sum by (le{', ' + by if by else ''}) (rate({metric}_bucket{sel}[{rng}])))"


def panel(title, targets, desc="", unit="short", ptype="timeseries", w=12, expect=None, stack=False, exemplars=False):
    p = {"title": title, "targets": targets, "desc": desc, "unit": unit, "type": ptype, "w": w, "stack": stack, "exemplars": exemplars}
    if expect:
        assert expect in SKIP_REASONS, expect
        p["expect"] = expect
    return p


def render(uid, title, description, rows, variables=()):
    panels, pid, y = [], 1, 0
    for row_title, items in rows:
        panels.append({"type": "row", "title": row_title, "id": pid, "collapsed": False, "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []})
        pid += 1
        y += 1
        x = 0
        for it in items:
            w = it["w"]
            if x + w > 24:
                x = 0
                y += 8
            ptype = it["type"]
            desc = it["desc"]
            if "expect" in it:
                desc = f"[no data until: {it['expect']}] {desc}".strip()
            p = {
                "type": ptype,
                "title": it["title"],
                "description": desc,
                "datasource": DS,
                "id": pid,
                "gridPos": {"h": 8, "w": w, "x": x, "y": y},
                "fieldConfig": {"defaults": {"unit": it["unit"], **({"min": 0, "max": 1} if it["unit"] == "percentunit" else {})}, "overrides": []},
                "targets": [{"datasource": DS, "refId": chr(65 + i), "expr": t["expr"], "legendFormat": t["legend"], **({"exemplar": True} if it["exemplars"] else {})} for i, t in enumerate(it["targets"])],
            }
            if ptype == "timeseries":
                p["options"] = {"legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull", "max"]}, "tooltip": {"mode": "multi"}}
                if it["stack"]:
                    p["fieldConfig"]["defaults"]["custom"] = {"stacking": {"mode": "normal"}, "fillOpacity": 30}
            elif ptype == "heatmap":
                p["targets"] = [{**t, "format": "heatmap"} for t in p["targets"]]
                p["options"] = {"calculate": False, "yAxis": {"unit": it["unit"]}, "exemplars": {"color": "rgba(255,0,255,0.7)"}, "cellGap": 1}
            elif ptype == "stat":
                p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}, "colorMode": "value", "graphMode": "area"}
            elif ptype == "table":
                p["targets"] = [{**t, "instant": True, "format": "table"} for t in p["targets"]]
            if "expect" in it:
                p["ep"] = {"expect": it["expect"]}  # read by the no-data test
            panels.append(p)
            pid += 1
            x += w
        y += 8
    templating = []
    for name, query, label in variables:
        templating.append({
            "name": name, "label": label, "type": "query", "datasource": DS, "refresh": 2, "includeAll": True, "multi": True,
            "allValue": ".+", "current": {"selected": True, "text": "All", "value": "$__all"},
            "query": {"query": query, "refId": "var"}, "definition": query, "sort": 1,
        })
    return {
        "uid": uid, "title": title, "description": description, "tags": ["eventpulse", "stage-7"], "timezone": "utc",
        "schemaVersion": 39, "version": 1, "refresh": "10s", "time": {"from": "now-30m", "to": "now"},
        "templating": {"list": templating},
        "annotations": {"list": [{
            "name": "Deploys", "datasource": DS, "enable": True, "iconColor": "rgba(0, 211, 255, 1)",
            # step 7b turns each rollout into a change of ep_build_info{version}; until then this stays empty
            "expr": "changes(ep_build_info[2m]) > 0", "titleFormat": "deploy {{service}} {{version}}", "step": "1m",
        }]},
        "editable": True, "panels": panels,
    }


ING = 'service="ingest-api"'
RED_SEL = 'service=~"$service"'

PIPELINE = render("ep-s7-pipeline", "EventPulse / Pipeline overview (Stage 7)",
    "The whole path at a glance: ingest, Kafka, the sinks, the processor, freshness, notifications. Per-service detail: Service RED; per group: Consumers.", [
    ("Ingest", [
        panel("Ingest requests by status (/s)", [q(f'sum by (code) (rate(http_server_requests_total{{{ING}, route="/v1/events"}}[1m]))', "{{code}}")], unit="reqps", w=8, stack=True),
        # `or vector(0)`: with no 5xx at all the numerator has no series, and the ratio must read 0, not "no data"
        panel("Ingest error ratio (5xx)", [q(f'(sum(rate(http_server_requests_total{{{ING}, route="/v1/events", code=~"5.."}}[5m])) or vector(0)) / clamp_min(sum(rate(http_server_requests_total{{{ING}, route="/v1/events"}}[5m])), 1e-9)', "5xx ratio")], unit="percentunit", w=8),
        panel("Ingest latency p50 / p99 (SLO: under 50 ms)", [q(pq(0.5, "http_server_request_duration_seconds", "", f'{{{ING}, route="/v1/events"}}'), "p50"), q(pq(0.99, "http_server_request_duration_seconds", "", f'{{{ING}, route="/v1/events"}}'), "p99")], unit="s", w=8, exemplars=True),
    ]),
    ("Kafka", [
        panel("Records produced by topic (/s)", [q("sum by (topic) (rate(ep_producer_records_total[1m]))", "{{topic}}")], unit="ops", w=12),
        panel("Consumer group lag (kafka-exporter)", [q("sum by (consumergroup) (kafka_consumergroup_lag_sum)", "{{consumergroup}}")], w=12),
    ]),
    ("Sinks, processor, freshness", [
        panel("ClickHouse sink rows written by role (/s)", [q("sum by (role) (rate(ep_ch_sink_rows_inserted_total[1m]))", "{{role}}")], unit="ops", w=8),
        panel("Processor events merged (/s)", [q("sum(rate(ep_processor_events_total[1m]))", "events")], unit="ops", w=8),
        panel("Freshness p99 by path (prober)", [q(pq(0.99, "ep_freshness_seconds", "path"), "{{path}}")], unit="s", w=8),
    ]),
    ("Notifications and SLOs", [
        panel("Notification delivery latency p99", [q(pq(0.99, "ep_notifier_delivery_latency_seconds", ""), "p99")], unit="s", w=12, expect="notifier",
              desc="ep_notifier_delivery_latency_seconds: from the alert transition to the webhook's response."),
        panel("SLO status: errors over 5 m", [q("slo:sli_error:ratio_rate5m", "{{slo}}")], unit="percentunit", ptype="stat", w=12,
              desc="The SLIs of deploy/observability/slo.yaml (recording rules: rules/slo.generated.yml); the SLO dashboard has budgets and burn rates."),
    ]),
])

SERVICE_RED = render("ep-s7-service-red", "EventPulse / Service RED (Stage 7)",
    "Rate, errors, duration of every HTTP service (http_server_* by route template), in-flight and running versions. Exemplars in the heatmap open the trace in Tempo.", [
    ("Rate and errors", [
        panel("Requests by route (/s)", [q(f"sum by (service, route) (rate(http_server_requests_total{{{RED_SEL}}}[1m]))", "{{service}} {{route}}")], unit="reqps", w=12),
        panel("Error ratio by code class", [q(f'sum by (service, code) (rate(http_server_requests_total{{{RED_SEL}, code=~"[45].."}}[5m])) / ignoring(code) group_left sum by (service) (rate(http_server_requests_total{{{RED_SEL}}}[5m]))', "{{service}} {{code}}")], unit="percentunit", w=12),
    ]),
    ("Duration", [
        panel("Latency heatmap (exemplars: trace_id)", [q(f"sum by (le) (rate(http_server_request_duration_seconds_bucket{{{RED_SEL}}}[1m]))", "{{le}}")], unit="s", ptype="heatmap", w=12, exemplars=True),
        panel("Latency p50 / p99 by route", [q(pq(0.5, "http_server_request_duration_seconds", "service, route", f"{{{RED_SEL}}}"), "p50 {{service}} {{route}}"), q(pq(0.99, "http_server_request_duration_seconds", "service, route", f"{{{RED_SEL}}}"), "p99 {{service}} {{route}}")], unit="s", w=12, exemplars=True),
    ]),
    ("Saturation and versions", [
        panel("In-flight requests", [q(f"sum by (service) (http_server_requests_in_flight{{{RED_SEL}}})", "{{service}}")], w=8),
        panel("Event loop lag p99", [q(f'max by (job) (nodejs_eventloop_lag_p99_seconds)', "{{job}}")], unit="s", w=8),
        panel("Running versions", [q(f"count by (service, version) (ep_build_info{{{RED_SEL}}})", "{{service}} {{version}}")], ptype="table", w=8),
    ]),
], variables=[("service", "label_values(ep_build_info, service)", "service")])

CONSUMERS = render("ep-s7-consumers", "EventPulse / Consumers (Stage 7)",
    "Every Kafka consumer, the same metrics everywhere (ep_consumer_*, packages/kafka-config): lag as the client sees it, throughput, batch duration, rebalances, assignment.", [
    ("Lag and throughput", [
        panel("Lag per partition (client view)", [q('sum by (service, topic, partition) (ep_consumer_lag{service=~"$service"})', "{{service}} {{topic}}[{{partition}}]")], w=12),
        panel("Records processed by outcome (/s)", [q('sum by (service, topic, outcome) (rate(ep_consumer_records_total{service=~"$service"}[1m]))', "{{service}} {{topic}} {{outcome}}")], unit="ops", w=12),
    ]),
    ("Batches and the group", [
        panel("Batch duration p50 / p99", [q(pq(0.5, "ep_consumer_batch_duration_seconds", "service, topic", '{service=~"$service"}'), "p50 {{service}} {{topic}}"), q(pq(0.99, "ep_consumer_batch_duration_seconds", "service, topic", '{service=~"$service"}'), "p99 {{service}} {{topic}}")], unit="s", w=8),
        panel("Rebalances (assign / revoke) per 5 min", [q('sum by (service, group, reason) (increase(ep_consumer_rebalances_total{service=~"$service", group=~"$group"}[5m]))', "{{service}} {{group}} {{reason}}")], w=8),
        panel("Assigned partitions", [q('sum by (service, group) (ep_consumer_assigned_partitions{service=~"$service", group=~"$group"})', "{{service}} {{group}}")], w=8),
    ]),
    ("Autoscaling", [
        panel("Consumer replicas and the lag KEDA reads", [q('sum by (deployment) (kube_deployment_status_replicas_ready{namespace="ep-app"})', "replicas {{deployment}}"), q('sum by (scaledObject) (keda_scaler_metrics_value)', "lag {{scaledObject}}")], w=24, expect="k8s",
              desc="KEDA on Kafka lag (step 6b); the detail is on the Autoscaling dashboard."),
    ]),
], variables=[("service", "label_values(ep_consumer_assigned_partitions, service)", "service"), ("group", "label_values(ep_consumer_assigned_partitions, group)", "group")])

RESOURCES = render("ep-s7-resources", "EventPulse / Resources USE (Stage 7)",
    "Kubernetes resources: CPU against request and limit, throttling, memory against limit, OOM kills, restarts, node pressure, volumes. Empty in compose (cAdvisor and kube-state-metrics come with the cluster, step 3a).", [
    ("CPU", [
        panel("CPU used vs request vs limit (cores)", [q('sum by (pod) (rate(container_cpu_usage_seconds_total{namespace=~"eventpulse.*", container!=""}[2m]))', "used {{pod}}"), q('sum by (pod) (kube_pod_container_resource_requests{namespace=~"eventpulse.*", resource="cpu"})', "request {{pod}}"), q('sum by (pod) (kube_pod_container_resource_limits{namespace=~"eventpulse.*", resource="cpu"})', "limit {{pod}}")], w=12, expect="k8s"),
        panel("CPU throttling (throttled periods / periods)", [q('sum by (pod) (rate(container_cpu_cfs_throttled_periods_total{namespace=~"eventpulse.*"}[5m])) / clamp_min(sum by (pod) (rate(container_cpu_cfs_periods_total{namespace=~"eventpulse.*"}[5m])), 1e-9)', "{{pod}}")], unit="percentunit", w=12, expect="k8s",
              desc="Above ~25% a CPU limit is slowing the pod even when average usage looks low: the latency SLO suffers first."),
    ]),
    ("Memory and restarts", [
        panel("Memory working set vs limit", [q('sum by (pod) (container_memory_working_set_bytes{namespace=~"eventpulse.*", container!=""})', "used {{pod}}"), q('sum by (pod) (kube_pod_container_resource_limits{namespace=~"eventpulse.*", resource="memory"})', "limit {{pod}}")], unit="bytes", w=8, expect="k8s"),
        panel("OOM kills", [q('sum by (pod) (kube_pod_container_status_last_terminated_reason{namespace=~"eventpulse.*", reason="OOMKilled"})', "{{pod}}")], w=8, expect="k8s"),
        panel("Container restarts (per 15 min)", [q('sum by (pod) (increase(kube_pod_container_status_restarts_total{namespace=~"eventpulse.*"}[15m]))', "{{pod}}")], w=8, expect="k8s"),
    ]),
    ("Nodes and volumes", [
        panel("Node pressure conditions", [q('sum by (node, condition) (kube_node_status_condition{condition=~"MemoryPressure|DiskPressure|PIDPressure", status="true"})', "{{node}} {{condition}}")], w=12, expect="k8s"),
        panel("PVC usage", [q('sum by (persistentvolumeclaim) (kubelet_volume_stats_used_bytes) / sum by (persistentvolumeclaim) (kubelet_volume_stats_capacity_bytes)', "{{persistentvolumeclaim}}")], unit="percentunit", w=12, expect="k8s"),
    ]),
])

DATA_PLANE = render("ep-s7-data-plane", "EventPulse / Data plane (Stage 7)",
    "Kafka, Postgres and PgBouncer, Redis, ClickHouse from their exporters (Stage 4-6 dashboards have the detail).", [
    ("Kafka", [
        panel("Brokers up", [q("max(kafka_brokers)", "brokers")], ptype="stat", w=8),
        panel("Under-replicated partitions", [q("sum by (topic) (kafka_topic_partition_under_replicated_partition)", "{{topic}}")], w=8),
        panel("In-sync replicas (min per topic)", [q("min by (topic) (kafka_topic_partition_in_sync_replica)", "{{topic}}")], w=8),
    ]),
    ("Postgres and PgBouncer", [
        panel("Postgres backends by state", [q('sum by (state) (pg_stat_activity_count{job="postgres"})', "{{state}}")], w=8),
        panel("Replica lag (s)", [q("max by (server) (ep:pg_replica_lag_seconds)", "{{server}}")], unit="s", w=8),
        panel("PgBouncer waiting clients", [q("sum by (database) (pgbouncer_pools_client_waiting_connections)", "{{database}}")], w=8),
    ]),
    ("Redis and ClickHouse", [
        panel("Redis memory used", [q("sum by (instance) (redis_memory_used_bytes)", "{{instance}}")], unit="bytes", w=8),
        panel("ClickHouse inserted rows (/s)", [q("sum(rate(ClickHouseProfileEvents_InsertedRows[1m]))", "rows")], unit="ops", w=8),
        panel("ClickHouse active parts (MergeTree)", [q("max(ClickHouseAsyncMetrics_TotalPartsOfMergeTreeTables)", "parts")], w=8),
    ]),
])

ENVOY = render("ep-s7-envoy", "EventPulse / Envoy (Stage 7)",
    "The edge proxy (step 5, docs/design/edge.md): downstream and upstream rates, upstream 5xx, retries, outlier ejections, health checks, pool overflow, and keep-alive reuse.", [
    ("Traffic", [
        panel("Downstream requests (/s)", [q('sum by (envoy_response_code_class) (rate(envoy_http_downstream_rq_xx{envoy_http_conn_manager_prefix="edge"}[1m]))', "{{envoy_response_code_class}}xx")], unit="reqps", w=12),
        panel("Upstream requests by cluster (/s)", [q("sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_rq_total[1m]))", "{{envoy_cluster_name}}")], unit="reqps", w=12),
    ]),
    ("Failures", [
        panel("Upstream 5xx (/s)", [q('sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_rq_xx{envoy_response_code_class="5"}[1m])) or vector(0)', "{{envoy_cluster_name}}")], unit="reqps", w=6,
              desc="The series appears with the first 5xx; 0 until then."),
        panel("Retries (/s)", [q("sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_rq_retry[1m]))", "{{envoy_cluster_name}}")], w=6),
        panel("Outlier ejections", [q("sum by (envoy_cluster_name) (envoy_cluster_outlier_detection_ejections_active)", "{{envoy_cluster_name}}")], w=6),
        panel("Health check failures / pool overflow", [q("sum by (envoy_cluster_name) (rate(envoy_cluster_health_check_failure[5m]))", "hc {{envoy_cluster_name}}"), q("sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_cx_overflow[5m]))", "overflow {{envoy_cluster_name}}")], w=6),
    ]),
    ("Keep-alive", [
        panel("Upstream connections opened / closed by the upstream (/s)", [q("sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_cx_total[5m]))", "opened {{envoy_cluster_name}}"), q("sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_cx_destroy_remote[5m]))", "closed by upstream {{envoy_cluster_name}}")], w=12,
              desc="With keep-alive working both stay near 0 under steady load: connections are reused, and Envoy (60 s idle) always closes before Node (65 s)."),
        panel("Upstream healthy hosts", [q("sum by (envoy_cluster_name) (envoy_cluster_membership_healthy)", "{{envoy_cluster_name}}")], w=12),
    ]),
])

AUTOSCALING = render("ep-s7-autoscaling", "EventPulse / Autoscaling (Stage 7)",
    "HPA on CPU for the APIs and Envoy (step 6a), KEDA on Kafka lag for the consumers (step 6b), the partition-parallel rule engine (step 6c): replicas, the metric each scaler reads against its target, scale events next to the rebalances they cause. docs/design/autoscaling.md.", [
    ("Replicas", [
        panel("Desired vs current replicas (every HPA; KEDA's are keda-hpa-<name>)", [q("sum by (horizontalpodautoscaler) (kube_horizontalpodautoscaler_status_desired_replicas)", "desired {{horizontalpodautoscaler}}"), q("sum by (horizontalpodautoscaler) (kube_horizontalpodautoscaler_status_current_replicas)", "current {{horizontalpodautoscaler}}")], w=12, expect="k8s"),
        panel("Ready replicas per Deployment", [q('sum by (deployment) (kube_deployment_status_replicas_ready{namespace="ep-app"})', "{{deployment}}")], w=12, expect="k8s"),
    ]),
    ("HPA on CPU (APIs, Envoy)", [
        panel("CPU used / requested (the HPA's metric) vs target", [q('sum by (horizontalpodautoscaler) (kube_horizontalpodautoscaler_status_target_metric{metric_name="cpu", metric_target_type="utilization"})', "used {{horizontalpodautoscaler}}"), q('sum by (horizontalpodautoscaler) (kube_horizontalpodautoscaler_spec_target_metric{metric_name="cpu", metric_target_type="utilization"})', "target {{horizontalpodautoscaler}}")], unit="percent", w=12, expect="k8s",
              desc="Utilization of the CPU REQUEST (ADR 0029: no CPU limit). Above the target the HPA adds pods within 15 s; below it removes one per minute after a 5-minute window."),
        panel("Ingest p99 latency while scaling", [q(pq(0.99, "http_server_request_duration_seconds", "service", '{service="ingest-api"}'), "p99 ingest-api")], unit="s", w=12,
              desc="The target was set below the per-pod CPU at which p99 crosses 50 ms (docs/design/autoscaling.md)."),
    ]),
    ("KEDA on Kafka lag (consumers)", [
        panel("Lag the scaler reads vs threshold x replicas", [q("sum by (scaledObject) (keda_scaler_metrics_value)", "lag {{scaledObject}}")], w=12, expect="k8s",
              desc="KEDA wants ceil(lag / lagThreshold) replicas, capped by the partitions with lag (limitToPartitionsWithLag) and maxReplicaCount = the topic's partitions."),
        panel("Consumer group lag (kafka-exporter)", [q("sum by (consumergroup) (kafka_consumergroup_lag)", "{{consumergroup}}")], w=12, expect="k8s"),
        panel("Scaler active / paused / errors", [q("sum by (scaledObject) (keda_scaler_active)", "active {{scaledObject}}"), q("sum by (scaledObject) (keda_scaled_object_paused)", "paused {{scaledObject}}"), q("sum by (scaledObject) (rate(keda_scaler_detail_errors_total[5m]))", "errors {{scaledObject}}")], w=12, expect="k8s"),
        panel("Scale events vs rebalances (per 10 min)", [q('sum by (deployment) (changes(kube_deployment_spec_replicas{namespace="ep-app"}[10m]))', "replica changes {{deployment}}"), q("sum by (service, group) (increase(ep_consumer_rebalances_total[10m]))", "rebalances {{service}} {{group}}")], w=12, expect="k8s",
              desc="Every scale event of a consumer is a rebalance of its group (eager assignment: every member pauses). Flapping shows up here first."),
    ]),
    ("Rule engine (partition-parallel, step 6c)", [
        panel("Partitions owned per instance", [q("sum by (instance) (ep_rule_engine_assigned_partitions)", "{{instance}}")], w=8),
        panel("Fenced writes and claims (per 10 min)", [q("sum(increase(ep_rule_engine_fenced_writes_total[10m]))", "fenced writes"), q("sum(increase(ep_rule_engine_partition_claims_total[10m]))", "claims")], w=8,
              desc="A fenced write = a zombie owner (paused while its partitions moved) stopped from committing. Claims rise with every rebalance."),
        panel("Records off their tenant's partition", [q("sum(rate(ep_rule_engine_misplaced_records_total[5m]))", "misplaced /s")], w=8,
              desc="Must be 0 before running more than one engine (docs/runbooks/rule-engine-partitioning.md)."),
    ]),
])

SLO = render("ep-s7-slo", "EventPulse / SLOs (Stage 7)",
    "The SLOs of deploy/observability/slo.yaml (step 4a): SLI, error budget remaining, burn rate per alert window (docs/slo.md), and the invariant (the canary) and the alerting pipeline's heartbeat (the deadman).", [
    ("SLIs and budgets", [
        panel("SLI (good / valid) over 30 d", [q("1 - slo:sli_error:ratio_rate30d", "{{slo}}")], unit="percentunit", w=12),
        panel("Error budget remaining (30 d)", [q("slo:error_budget_remaining:ratio", "{{slo}}")], unit="percentunit", w=12,
              desc="1 = untouched, 0 = spent, below 0 = the SLO is missed (error budget policy: docs/slo.md)."),
    ]),
    ("Burn rates (x the budget rate)", [
        panel("1 h and 5 m: page above 14.4 on both", [q("slo:sli_error:ratio_rate1h / on (slo) (1 - slo:objective:ratio)", "1h {{slo}}"), q("slo:sli_error:ratio_rate5m / on (slo) (1 - slo:objective:ratio)", "5m {{slo}}")], w=12),
        panel("6 h and 30 m: page above 6; 3 d: ticket above 1", [q("slo:sli_error:ratio_rate6h / on (slo) (1 - slo:objective:ratio)", "6h {{slo}}"), q("slo:sli_error:ratio_rate30m / on (slo) (1 - slo:objective:ratio)", "30m {{slo}}"), q("slo:sli_error:ratio_rate3d / on (slo) (1 - slo:objective:ratio)", "3d {{slo}}")], w=12),
    ]),
    ("Invariant and alerting pipeline", [
        panel("Canary: acknowledged events lost / verified (10 m)", [q("sum(increase(ep_canary_lost_total[10m]))", "lost (pages)"), q("sum(increase(ep_canary_verified_total[10m]))", "verified")], w=8,
              desc="tools/canary: one traced event every 5 s, each acknowledged one looked up in ClickHouse (AcknowledgedEventLost)."),
        panel("Canary: acknowledged -> visible in ClickHouse p99", [q(pq(0.99, "ep_canary_visibility_seconds", ""), "p99")], unit="s", w=8),
        panel("Deadman: seconds since the last Watchdog heartbeat", [q("max(ep_deadman_last_heartbeat_age_seconds)", "age")], unit="s", w=8,
              desc="Alarms above 180 s (docs/runbooks/watchdog.md): the alerting pipeline itself is down."),
    ]),
])

DASHBOARDS = {
    "pipeline-overview": PIPELINE, "service-red": SERVICE_RED, "consumers": CONSUMERS, "resources-use": RESOURCES,
    "data-plane": DATA_PLANE, "envoy": ENVOY, "autoscaling": AUTOSCALING, "slo": SLO,
}

if __name__ == "__main__":
    for name, d in DASHBOARDS.items():
        (HERE / f"{name}.json").write_text(json.dumps(d, indent=2) + "\n")
        n = sum(1 for p in d["panels"] if p["type"] != "row")
        skip = sum(1 for p in d["panels"] if "ep" in p)
        print(f"{name}.json: {n} panels ({skip} without data until their step or Kubernetes)")
