#!/usr/bin/env python3
"""C8 order checker: the consumer side of the outbox experiment.

There is no Stage 3 service that consumes config.changed yet, so C8 needs its own consumer to see what a real one
would see. run.sh pipes a Kafka console consumer into this script:

    kafka-console-consumer.sh --topic <trial topic> --from-beginning \
        --property print.partition=true --property print.offset=true --property print.headers=true \
        --property print.key=true --property print.value=false  |  python3 -u order-check.py ...

Every line is one message: "Partition:<p>  Offset:<o>  event_id:<uuid>,version:<n>,content-type:...,outbox_id:<id>  <tenant>"
(tab separated). I do not decode the Avro value: the relay copies event_id and version into the headers, and the
key is the tenant id, which is all an applyIfNewer consumer looks at.

Per tenant (the key, so one partition) it keeps the highest version seen and every event_id, and counts:
    consumed       messages read
    distinct       different event_ids
    duplicates     a message whose event_id was already seen (a republished copy)
    violations     a NEW event_id whose version is lower than one already seen for that tenant: the order is broken
                   (same definition as orderViolations() in tests/correctness/src/outbox.ts)
    depth_max      the largest (highest seen - version) of a violation: how far back the late message was
    max_copies     the most copies one event_id has
    version_gaps   (at the end) versions missing between 1 and the highest one, summed over tenants: a lost change
                   as the consumer sees it. Each trial uses fresh tenants, so versions start at 1.

Outputs:
    --textfile DIR   ep_c8.prom for node_exporter's textfile collector, rewritten every 0.5 s (atomic rename),
                     removed at the end so the series go stale. Counters as totals of this trial, labelled with
                     --labels (testid, part, variant, moment).
    --state FILE     key=value lines with every count, rewritten with the textfile and once more at the end.
    --violations F   one line per violation: tenant, version, highest version seen before it, outbox_id, partition,
                     offset. run.sh splits them into the backlog and the steady phase by outbox_id.
Stops at end of input (run.sh kills the console consumer) or on SIGTERM; both write the final state.
"""
import argparse, os, signal, sys, threading

ap = argparse.ArgumentParser()
ap.add_argument("--textfile", required=True)
ap.add_argument("--state", required=True)
ap.add_argument("--violations", required=True)
ap.add_argument("--labels", default="", help="k=v,k=v added to every series (testid, part, variant, moment)")
ap.add_argument("--interval", type=float, default=0.5)
args = ap.parse_args()

labels = ",".join(f'{k}="{v}"' for k, v in (kv.split("=", 1) for kv in args.labels.split(",") if kv))
prom = os.path.join(args.textfile, "ep_c8.prom")

lock = threading.Lock()
c = dict(consumed=0, distinct=0, duplicates=0, violations=0, depth_max=0, max_copies=0, bad_lines=0, version_gaps=0)
copies = {}            # event_id -> copies seen
maxv = {}              # tenant -> highest version seen
versions = {}          # tenant -> set of versions seen
vf = open(args.violations, "w")


def parse(line):
    """(partition, offset, headers dict, key) or None."""
    part = off = None
    headers = None
    key = None
    fields = line.rstrip("\n").split("\t")
    for i, f in enumerate(fields):
        if f.startswith("Partition:"):
            part = f[len("Partition:"):]
        elif f.startswith("Offset:"):
            off = f[len("Offset:"):]
        elif "event_id:" in f:
            headers = {}
            for kv in f.split(","):
                k, _, v = kv.partition(":")
                headers[k] = v
            if i + 1 < len(fields):
                key = fields[i + 1]
    if headers is None or key is None or "event_id" not in headers or "version" not in headers:
        return None
    return part, off, headers, key


def write_state(final=False):
    with lock:
        snap = dict(c)
    if final:
        gaps = 0
        for t, vs in versions.items():
            gaps += maxv[t] - len(vs)
        snap["version_gaps"] = gaps
        snap["tenants"] = len(versions)
    tmp = args.state + ".tmp"
    with open(tmp, "w") as f:
        for k, v in snap.items():
            f.write(f"{k}={v}\n")
    os.replace(tmp, args.state)
    if final:
        try:
            os.remove(prom)
        except FileNotFoundError:
            pass
        return
    lines = []
    for name, key, kind, help_ in [
        ("ep_c8_consumed_total", "consumed", "counter", "C8 checker: config.changed messages read in this trial"),
        ("ep_c8_distinct_events", "distinct", "gauge", "C8 checker: different event_ids read"),
        ("ep_c8_duplicates_total", "duplicates", "counter", "C8 checker: messages whose event_id was already read (republished copies)"),
        ("ep_c8_order_violations_total", "violations", "counter", "C8 checker: new event_ids older than a version already read for the tenant"),
        ("ep_c8_reorder_depth_max", "depth_max", "gauge", "C8 checker: largest (highest version seen - version) of a violation"),
        ("ep_c8_max_copies", "max_copies", "gauge", "C8 checker: most copies of one event_id"),
    ]:
        lines += [f"# HELP {name} {help_}", f"# TYPE {name} {kind}", f"{name}{{{labels}}} {snap[key]}"]
    tmp = prom + ".tmp"
    with open(tmp, "w") as f:
        f.write("\n".join(lines) + "\n")
    os.replace(tmp, prom)  # atomic: node_exporter never reads a half-written file


stop = threading.Event()


def ticker():
    while not stop.wait(args.interval):
        write_state()


def on_term(*_):
    stop.set()
    write_state(final=True)
    vf.close()
    sys.exit(0)


signal.signal(signal.SIGTERM, on_term)
write_state()
threading.Thread(target=ticker, daemon=True).start()

for line in sys.stdin:
    p = parse(line)
    if p is None:
        with lock:
            c["bad_lines"] += 1
        continue
    part, off, h, tenant = p
    eid = h["event_id"].lower()
    v = int(h["version"])
    with lock:
        c["consumed"] += 1
        n = copies.get(eid, 0) + 1
        copies[eid] = n
        c["max_copies"] = max(c["max_copies"], n)
        if n > 1:
            c["duplicates"] += 1
            continue
        c["distinct"] += 1
        hi = maxv.get(tenant, 0)
        if v < hi:
            c["violations"] += 1
            c["depth_max"] = max(c["depth_max"], hi - v)
            vf.write(f"{tenant}\t{v}\t{hi}\t{h.get('outbox_id', '')}\t{part}\t{off}\n")
        maxv[tenant] = max(hi, v)
        versions.setdefault(tenant, set()).add(v)

stop.set()
write_state(final=True)
vf.close()
