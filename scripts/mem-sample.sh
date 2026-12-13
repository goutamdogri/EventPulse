#!/usr/bin/env bash
# Stage 7 step 0 (make mem-sample): peak memory of every compose container and every Node service started by make up
# (.run/<name>.pid), sampled every INTERVAL seconds for DURATION seconds. Used for the RAM budget of the local k3d
# cluster (docs/design/deployment.md). Run it during load (for example next to make audit) to get working sets.
#
#   scripts/mem-sample.sh [DURATION=72] [INTERVAL=4]    -> table on stdout, raw samples in .run/mem-sample.txt
set -euo pipefail
cd "$(dirname "$0")/.."
DURATION=${1:-${DURATION:-72}}
INTERVAL=${2:-${INTERVAL:-4}}
OUT=.run/mem-sample.txt
mkdir -p .run; : > "$OUT"

end=$(( $(date +%s) + DURATION ))
while [ "$(date +%s)" -lt "$end" ]; do
  docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' | awk '{print "container", $1, $2}' >> "$OUT"
  for f in .run/*.pid; do
    [ -e "$f" ] || continue
    p=$(cat "$f"); [ -d "/proc/$p" ] || continue
    echo "process $(basename "$f" .pid) $(( $(ps -o rss= -p "$p") / 1024 ))MiB" >> "$OUT"
  done
  sleep "$INTERVAL"
done

python3 -I - "$OUT" <<'EOF'
import re, sys, collections
peak = collections.defaultdict(float)
for line in open(sys.argv[1]):
    kind, name, usage = line.split()[:3]
    m = re.match(r'([\d.]+)(GiB|MiB|KiB|kB|MB|B)', usage)
    if not m: continue
    v, u = float(m.group(1)), m.group(2)
    v = v * 1024 if u == 'GiB' else v / 1024 if u in ('KiB', 'kB') else v / 1048576 if u == 'B' else v
    peak[(kind, name)] = max(peak[(kind, name)], v)
total = collections.defaultdict(float)
print(f"{'kind':10} {'name':34} {'peak MiB':>9}")
for (kind, name), v in sorted(peak.items()):
    print(f"{kind:10} {name:34} {v:9.0f}"); total[kind] += v
for kind, v in total.items():
    print(f"{'total':10} {kind:34} {v:9.0f}")
EOF
