#!/usr/bin/env python3
"""Stage 5 dashboards (step 11): limiter, cache, isolation, rule engine, notifier.

Written as data here and rendered to <name>.json next to this file (Grafana 13, schemaVersion 39, the provisioned
datasource uid "prometheus"), so a metric rename is one edit. Imported by hand like the other stage JSONs (Grafana
provisions only infra/compose/grafana/ui-dashboards/):   python3 infra/observability/dashboards/stage-5/generate.py
"""
import json
from pathlib import Path

DS = {"type": "prometheus", "uid": "prometheus"}
HERE = Path(__file__).parent


def q(expr, legend=""):
    return {"expr": expr, "legend": legend}


def p99(metric, by, rng="1m", sel=""):
    return f"histogram_quantile(0.99, sum by (le, {by}) (rate({metric}_bucket{sel}[{rng}])))"


def p50(metric, by, rng="1m", sel=""):
    return f"histogram_quantile(0.5, sum by (le, {by}) (rate({metric}_bucket{sel}[{rng}])))"


def dashboard(uid, title, description, rows):
    panels, pid, y = [], 1, 0
    for row_title, items in rows:
        panels.append({"type": "row", "title": row_title, "id": pid, "collapsed": False, "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []})
        pid += 1
        y += 1
        x = 0
        for it in items:
            w = it.get("w", 12)
            if x + w > 24:
                x = 0
                y += 8
            ptype = it.get("type", "timeseries")
            panel = {
                "type": ptype,
                "title": it["title"],
                "description": it.get("desc", ""),
                "datasource": DS,
                "id": pid,
                "gridPos": {"h": 8, "w": w, "x": x, "y": y},
                "fieldConfig": {"defaults": {"unit": it.get("unit", "short"), **({"min": 0, "max": 1} if it.get("unit") == "percentunit" else {})}, "overrides": []},
                "options": {"legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull", "max"]}, "tooltip": {"mode": "multi"}} if ptype == "timeseries" else {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}, "colorMode": "value", "graphMode": "area"},
                "targets": [{"datasource": DS, "refId": chr(65 + i), "expr": t["expr"], "legendFormat": t["legend"]} for i, t in enumerate(it["targets"])],
            }
            if it.get("stack"):
                panel["fieldConfig"]["defaults"]["custom"] = {"stacking": {"mode": "normal"}, "fillOpacity": 30}
            panels.append(panel)
            pid += 1
            x += w
        y += 8
    return {
        "uid": uid, "title": title, "description": description, "tags": ["eventpulse", "stage-5"], "timezone": "utc",
        "schemaVersion": 39, "version": 1, "refresh": "5s", "time": {"from": "now-30m", "to": "now"},
        "templating": {"list": []}, "annotations": {"list": []}, "editable": True, "panels": panels,
    }


ING = '{job="eventpulse-nodejs"}'

LIMITER = dashboard("ep-stage5-limiter", "EventPulse Stage 5 - Rate limiter (S5-F1..F4)", "Per-tenant decisions, fallback and breaker, Redis RTT, lease. G19 / G21.", [
    ("Decisions", [
        {"title": "Requests per tenant and decision (/s)", "desc": "ep_ratelimit_requests_total: allowed = passed the check, denied = 429 or 413.", "unit": "reqps", "stack": True,
         "targets": [q("sum by (tenant, decision) (rate(ep_ratelimit_requests_total[1m]))", "{{tenant}} {{decision}}")]},
        {"title": "Denied per tenant and reason (/s)", "desc": "rate = 429, payload = 413, inflight = per-node bulkhead.", "unit": "reqps",
         "targets": [q("sum by (tenant, reason) (rate(ep_ratelimit_denied_total[1m]))", "{{tenant}} {{reason}}")]},
        {"title": "Decisions by source (/s)", "desc": "source redis = the shared bucket, lease = a leased balance; local / failopen = the failure policy (G21; closed answers 503, not a decision).", "unit": "reqps",
         "targets": [q("sum by (source, decision) (rate(ep_ratelimit_decisions_total[1m]))", "{{source}} {{decision}}")]},
        {"title": "Limit check duration p50 / p99", "unit": "s",
         "targets": [q(p50("ep_ingest_limit_check_duration_seconds", "outcome"), "p50 {{outcome}}"), q(p99("ep_ingest_limit_check_duration_seconds", "outcome"), "p99 {{outcome}}")]},
    ]),
    ("Failure policy (ADR 0016)", [
        {"title": "Fallback decisions by policy and reason (/s)", "desc": "timeout, conn, breaker_open ...", "unit": "reqps",
         "targets": [q("sum by (policy, reason) (rate(ep_ratelimit_fallback_total[1m]))", "{{policy}} {{reason}}")]},
        {"title": "Breaker state (0 closed, 1 half-open, 2 open)", "targets": [q("max by (instance, limiter) (ep_ratelimit_breaker_state)", "{{instance}} {{limiter}}")]},
        {"title": "Redis RTT p50 / p99", "unit": "s", "targets": [q(p50("ep_ratelimit_redis_rtt_seconds", "limiter"), "p50 {{limiter}}"), q(p99("ep_ratelimit_redis_rtt_seconds", "limiter"), "p99 {{limiter}}")]},
        {"title": "Redis calls by outcome (/s) and failovers", "unit": "short",
         "targets": [q("sum by (algorithm, outcome) (rate(ep_ratelimit_redis_calls_total[1m]))", "{{algorithm}} {{outcome}}"), q("sum by (instance) (increase(ep_ratelimit_failovers_total[5m]))", "failovers 5m {{instance}}")]},
    ]),
    ("Lease mode (LIMITER_MODE=lease)", [
        {"title": "Lease calls by outcome (/s)", "unit": "reqps", "targets": [q("sum by (outcome) (rate(ep_ratelimit_lease_requests_total[1m]))", "{{outcome}}")]},
        {"title": "Local hits vs tokens granted / expired (/s)", "unit": "short",
         "targets": [q("sum by (decision) (rate(ep_ratelimit_lease_local_hits_total[1m]))", "local {{decision}}"), q("sum(rate(ep_ratelimit_lease_granted_tokens_total[1m]))", "granted"), q("sum(rate(ep_ratelimit_lease_expired_tokens_total[1m]))", "expired")]},
    ]),
])

CACHE = dashboard("ep-stage5-cache", "EventPulse Stage 5 - Config cache (S5-F5)", "Hit ratio per level, origin loads, invalidation lag, TTL distribution. G20.", [
    ("Hits", [
        {"title": "Hit ratio by cache and level", "desc": "hit / all requests at that level (negative entries count as hits: they answered).", "unit": "percentunit",
         "targets": [q('sum by (cache, level) (rate(ep_cache_requests_total{result=~"hit|negative"}[1m])) / sum by (cache, level) (rate(ep_cache_requests_total[1m]))', "{{cache}} {{level}}")]},
        {"title": "Requests by result (/s)", "unit": "reqps", "stack": True, "targets": [q("sum by (cache, level, result) (rate(ep_cache_requests_total[1m]))", "{{cache}} {{level}} {{result}}")]},
        {"title": "Stale served and coalesced loads (/s)", "desc": "stale-while-error; single-flight joins.", "unit": "short",
         "targets": [q("sum by (cache) (rate(ep_cache_stale_served_total[1m]))", "stale {{cache}}"), q("sum by (cache) (rate(ep_cache_coalesced_total[1m]))", "coalesced {{cache}}")]},
        {"title": "L1 entries", "targets": [q("sum by (instance, cache) (ep_cache_l1_entries)", "{{instance}} {{cache}}")]},
    ]),
    ("Origin (Postgres)", [
        {"title": "Origin loads by outcome (/s)", "unit": "short", "targets": [q("sum by (cache, outcome) (rate(ep_cache_origin_loads_total[1m]))", "{{cache}} {{outcome}}")]},
        {"title": "Origin load p99, in flight, queued", "unit": "short",
         "targets": [q(p99("ep_cache_origin_load_duration_seconds", "cache"), "p99 s {{cache}}"), q("sum by (cache) (ep_cache_origin_inflight)", "in flight {{cache}}"), q("sum by (cache) (ep_cache_origin_queue_depth)", "queued {{cache}}")]},
        {"title": "L2 errors by kind (/s)", "unit": "short", "targets": [q("sum by (cache, kind) (rate(ep_cache_l2_errors_total[1m]))", "{{cache}} {{kind}}")]},
        {"title": "Cross-node lease waits by outcome (/s)", "unit": "short", "targets": [q("sum by (cache, outcome) (rate(ep_cache_lease_waits_total[1m]))", "{{cache}} {{outcome}}")]},
    ]),
    ("Invalidation (config.changed)", [
        {"title": "Invalidation lag p50 / p99 (event committed -> entry dropped)", "unit": "s",
         "targets": [q(p50("ep_cache_invalidation_lag_seconds", "kind"), "p50 {{kind}}"), q(p99("ep_cache_invalidation_lag_seconds", "kind"), "p99 {{kind}}")]},
        {"title": "Invalidations by source (/s)", "unit": "short", "targets": [q("sum by (cache, source) (rate(ep_cache_invalidations_total[1m]))", "{{cache}} {{source}}")]},
        {"title": "Consumer caught up (1) and seconds since", "targets": [q("min by (instance) (ep_cache_invalidation_caught_up)", "caught up {{instance}}"), q("max by (instance) (ep_cache_invalidation_last_caught_up_age_seconds)", "age s {{instance}}")]},
        {"title": "TTL given to entries p50 / p99", "desc": "ep_cache_ttl_seconds: the jittered TTL per kind (positive / negative).", "unit": "s",
         "targets": [q(p50("ep_cache_ttl_seconds", "cache, level, kind", "5m"), "p50 {{cache}} {{level}} {{kind}}"), q(p99("ep_cache_ttl_seconds", "cache, level, kind", "5m"), "p99 {{cache}} {{level}} {{kind}}")]},
    ]),
])

ISOLATION = dashboard("ep-stage5-isolation", "EventPulse Stage 5 - Tenant isolation (S5-F10)", "Per-tenant ingest p99 and rejections during a noisy neighbor. G25 (make isolation-e2e).", [
    ("Per tenant", [
        {"title": "POST /v1/events p99 per tenant", "desc": "ep_http_request_duration_seconds, from the limit check to the response (the number G25 is stated on).", "unit": "s", "w": 24,
         "targets": [q(p99("ep_http_request_duration_seconds", "tenant", sel='{status_class="2xx"}'), "{{tenant}}")]},
        {"title": "429 per tenant (/s)", "unit": "reqps", "targets": [q('sum by (tenant) (rate(ep_ratelimit_denied_total{reason="rate"}[1m]))', "{{tenant}}")]},
        {"title": "4xx / 5xx per tenant (/s)", "unit": "reqps", "targets": [q('sum by (tenant, status_class) (rate(ep_http_request_duration_seconds_count{status_class=~"4xx|5xx"}[1m]))', "{{tenant}} {{status_class}}")]},
    ]),
    ("Node bulkheads", [
        {"title": "In flight and shed (/s)", "targets": [q("sum by (instance) (ep_ingest_inflight)", "in flight {{instance}}"), q("sum by (instance) (rate(ep_ingest_node_shed_total[1m]))", "shed/s {{instance}}")]},
        {"title": "Producer queue: top tenant share", "unit": "percentunit", "targets": [q("max by (instance) (ep_ingest_queue_top_tenant_share)", "{{instance}}")]},
        {"title": "Tenants in the producer bulkhead", "targets": [q("sum by (instance) (ep_ingest_bulkhead_tenants)", "{{instance}}")]},
        {"title": "Process CPU (s/s)", "desc": "the flood's cost on the node.", "unit": "short", "targets": [q(f"rate(process_cpu_seconds_total{ING}[1m])", "{{instance}}")]},
    ]),
])

RULES = dashboard("ep-stage5-rule-engine", "EventPulse Stage 5 - Rule engine (S5-F7)", "Evaluations, lag, transitions, suppressions, actions. G22.", [
    ("Evaluation", [
        {"title": "Evaluations by outcome (/s)", "unit": "short", "targets": [q("sum by (outcome) (rate(ep_rule_evaluations_total[1m]))", "{{outcome}}")]},
        {"title": "Evaluation lag p50 / p99", "desc": "basis window_end includes the processor and the grace; basis watermark is the engine alone.", "unit": "s",
         "targets": [q(p50("ep_rule_evaluation_lag_seconds", "basis"), "p50 {{basis}}"), q(p99("ep_rule_evaluation_lag_seconds", "basis"), "p99 {{basis}}")]},
        {"title": "Evaluation watermark behind wall clock", "unit": "s", "targets": [q("time() - max(ep_rule_eval_watermark_ms) / 1000", "watermark lag")]},
        {"title": "Open windows, rules loaded, leader", "targets": [q("sum by (instance) (ep_rule_open_windows)", "open windows {{instance}}"), q("sum by (instance) (ep_rule_rules_loaded)", "rules {{instance}}"), q("max by (instance) (ep_rule_engine_is_leader)", "leader {{instance}}")]},
    ]),
    ("Transitions and actions", [
        {"title": "Transitions by type (/min)", "unit": "short", "targets": [q("sum by (type) (rate(ep_rule_transitions_total[5m])) * 60", "{{type}}")]},
        {"title": "Suppressed windows by reason (/s)", "desc": "duplicate (replay / already evaluated), cooldown.", "unit": "short", "targets": [q("sum by (reason) (rate(ep_rule_suppressed_total[1m]))", "{{reason}}")]},
        {"title": "Actions by status (/min)", "desc": "pending (to the notifier), suppressed (over action_rate_per_min), storm (summary).", "unit": "short",
         "targets": [q("sum by (status) (rate(ep_rule_actions_total[5m])) * 60", "{{status}}")]},
        {"title": "Actions suppressed per tenant (/min)", "unit": "short", "targets": [q("sum by (tenant, reason) (rate(ep_rule_actions_suppressed_total[5m])) * 60", "{{tenant}} {{reason}}")]},
    ]),
    ("Input", [
        {"title": "aggregates.out records by outcome (/s)", "unit": "short", "targets": [q("sum by (outcome) (rate(ep_rule_records_total[1m]))", "{{outcome}}")]},
        {"title": "Late updates, gap-skipped windows, reloads", "unit": "short",
         "targets": [q("sum(rate(ep_rule_late_updates_total[5m])) * 60", "late updates/min"), q("sum(rate(ep_rule_gap_skipped_windows_total[5m])) * 60", "gap skipped/min"), q("sum by (source) (increase(ep_rule_reloads_total[5m]))", "reloads 5m {{source}}")]},
    ]),
])

NOTIFIER = dashboard("ep-stage5-notifier", "EventPulse Stage 5 - Notifier (S5-F8, S5-F9)", "Attempts, success per endpoint, retry tiers, breakers, DLQ, latency, SSRF blocks. G23 / G24.", [
    ("Delivery", [
        {"title": "Attempts by outcome (/s)", "unit": "short", "stack": True, "targets": [q("sum by (outcome) (rate(ep_notifier_attempts_total[1m]))", "{{outcome}}")]},
        {"title": "Success ratio per endpoint", "unit": "percentunit",
         "targets": [q('sum by (endpoint) (rate(ep_notifier_attempts_total{outcome="success"}[5m])) / sum by (endpoint) (rate(ep_notifier_attempts_total[5m]))', "{{endpoint}}")]},
        {"title": "Delivery latency (transition -> 2xx) p50 / p99", "unit": "s",
         "targets": [q("histogram_quantile(0.5, sum by (le) (rate(ep_notifier_delivery_latency_seconds_bucket[5m])))", "p50"), q("histogram_quantile(0.99, sum by (le) (rate(ep_notifier_delivery_latency_seconds_bucket[5m])))", "p99")]},
        {"title": "One attempt p99 per endpoint", "unit": "s", "targets": [q(p99("ep_notifier_delivery_duration_seconds", "endpoint", "5m"), "{{endpoint}}")]},
        {"title": "Actions by result (/s)", "unit": "short", "targets": [q("sum by (result) (rate(ep_notifier_actions_total[1m]))", "{{result}}")]},
        {"title": "Duplicates suppressed, endpoints disabled", "unit": "short",
         "targets": [q("sum(rate(ep_notifier_duplicates_suppressed_total[5m])) * 60", "duplicates/min"), q("sum(increase(ep_notifier_endpoints_disabled_total[1h]))", "disabled 1h")]},
    ]),
    ("Retries, breakers, bulkheads (ADR 0019)", [
        {"title": "Retries by tier (/min)", "unit": "short", "targets": [q("sum by (tier) (rate(ep_notifier_retry_total[5m])) * 60", "tier {{tier}}")]},
        {"title": "Deferred by reason (/min)", "desc": "breaker, endpoint_cap, tenant_cap, in_flight: not attempts.", "unit": "short", "targets": [q("sum by (reason) (rate(ep_notifier_deferred_total[5m])) * 60", "{{reason}}")]},
        {"title": "Breaker state per endpoint (0 closed, 1 half-open, 2 open)", "targets": [q("max by (endpoint) (ep_notifier_breaker_state)", "{{endpoint}}")]},
        {"title": "Breaker transitions (5m)", "unit": "short", "targets": [q("sum by (to) (increase(ep_notifier_breaker_transitions_total[5m]))", "to {{to}}")]},
        {"title": "Workers busy, held tier records, in flight", "targets": [q("sum(ep_notifier_workers_busy)", "workers busy"), q("sum(ep_notifier_held_records)", "held records"), q("sum(ep_notifier_inflight)", "in flight")]},
    ]),
    ("DLQ and security", [
        {"title": "DLQ size and oldest age", "targets": [q("max(ep_notifier_dlq_size)", "size"), q("max(ep_notifier_dlq_oldest_age_seconds)", "oldest age s")]},
        {"title": "Dead letters by reason (/min)", "unit": "short", "targets": [q("sum by (reason) (rate(ep_notifier_dlq_total[5m])) * 60", "{{reason}}")]},
        {"title": "SSRF blocks by stage and reason (1h)", "desc": "register (admin-api), connect / redirect (notifier); every block is a webhook_security_audit row.", "unit": "short", "w": 24,
         "targets": [q("sum by (stage, reason) (increase(ep_webhook_ssrf_blocked_total[1h]))", "{{stage}} {{reason}}")]},
    ]),
])

for name, d in [("limiter", LIMITER), ("cache", CACHE), ("isolation", ISOLATION), ("rule-engine", RULES), ("notifier", NOTIFIER)]:
    (HERE / f"{name}.json").write_text(json.dumps(d, indent=2) + "\n")
    print(f"wrote {name}.json: {sum(1 for p in d['panels'] if p['type'] != 'row')} panels")
