#!/usr/bin/env python3
"""Stage 9 dashboards (docs/plans/stage-9-server-build-plan.md). One "Realtime gateway" dashboard, extended by each
step that adds ep_gw_* metrics (step 0: lifecycle and process; 1: connections and auth; 2: data path; 3: throttle and
conflation; 4: backpressure; 5: resyncs; 6: pipeline status; 8: edge and fan-out; 9: budget).

Same rendering as stage-5/generate.py (Grafana 13, schemaVersion 39, datasource uid "prometheus"), reused from there,
like stage-6; tags say stage-9. Imported by hand like the other stage JSONs:
    python3 infra/observability/dashboards/stage-9/generate.py
"""
import importlib.util
import json
from pathlib import Path

HERE = Path(__file__).parent
_spec = importlib.util.spec_from_file_location("stage5_generate", HERE.parent / "stage-5" / "generate.py")
_s5 = importlib.util.module_from_spec(_spec)
# stage-5/generate.py writes its own JSONs when executed; import only its helpers.
_src = (HERE.parent / "stage-5" / "generate.py").read_text()
_helpers = _src.split('\nING = ')[0]
exec(compile(_helpers, str(HERE.parent / "stage-5" / "generate.py"), "exec"), _s5.__dict__)
q, p99, p50 = _s5.q, _s5.p99, _s5.p50


def dashboard(uid, title, description, rows):
    d = _s5.dashboard(uid, title, description, rows)
    d["tags"] = ["eventpulse", "stage-9"]
    return d


GW = '{job="eventpulse-realtime-gateway"}'

GATEWAY = dashboard("ep-stage9-gateway", "EventPulse Stage 9 - Realtime gateway",
    "services/realtime-gateway: instances, readiness, process resources. Later steps add connections, data path, "
    "throttle and conflation, backpressure, resyncs, pipeline status and fan-out. docs/realtime-protocol.md.", [
    ("Instances (step 0)", [
        {"title": "Up / ready / draining per instance", "desc": "up = Prometheus reaches it; ready = /readyz 200 (warm-up done, dependencies reachable); draining = after SIGTERM.",
         "targets": [q(f"up{GW}", "up {{instance}}"), q(f"ep_gw_ready{GW}", "ready {{instance}}"), q(f"ep_gw_draining{GW}", "draining {{instance}}")]},
        {"title": "Build per instance", "desc": "ep_gw_build_info: version and protocol version of each running instance (a rolling deploy shows two).",
         "targets": [q(f"ep_gw_build_info{GW}", "{{gateway}} v{{version}} protocol {{protocol}}")]},
    ]),
    ("Process (step 0)", [
        {"title": "Resident memory", "unit": "bytes", "desc": "RSS per instance. Step 9 turns this into memory per connection and the 1 h soak trend.",
         "targets": [q(f"process_resident_memory_bytes{GW}", "{{instance}}")]},
        {"title": "Heap used", "unit": "bytes", "targets": [q(f"nodejs_heap_size_used_bytes{GW}", "{{instance}}")]},
        {"title": "CPU (cores)", "targets": [q(f"rate(process_cpu_seconds_total{GW}[1m])", "{{instance}}")]},
        {"title": "Event loop lag p99 (s)", "unit": "s", "desc": "Default collector; step 2 adds ep_gw_event_loop_delay_seconds from monitorEventLoopDelay.",
         "targets": [q(f"nodejs_eventloop_lag_p99_seconds{GW}", "{{instance}}")]},
        {"title": "Open file descriptors", "desc": "One per connection: the first wall in the connection ramp (step 9) if ulimit -n is low.",
         "targets": [q(f"process_open_fds{GW}", "{{instance}}"), q(f"process_max_fds{GW}", "max {{instance}}")]},
    ]),
])

for name, d in [("gateway", GATEWAY)]:
    (HERE / f"{name}.json").write_text(json.dumps(d, indent=2) + "\n")
    print(f"wrote {name}.json: {sum(1 for p in d['panels'] if p['type'] != 'row')} panels")
