// Stage 7 step 6a (S7-F4): HPA on CPU for ingest-api (k3d, make k8s-up; k6 on the host through Envoy :18080).
//
//   calibrate   (AUTOSCALING_CALIBRATE=1 only) one pod, the rate stepped up: per-pod CPU and the server-side p99 at
//               each step; the CPU at which p99 crosses 50 ms is what the HPA target must stay below
//   scale-up    from min replicas, a load step well above what min replicas carry at the target: the HPA adds pods;
//               time from the step to the first new pod READY (target < 90 s locally); error rate within the SLO
//   scale-down  load back to a trickle: after the 5-minute stabilization window one pod per minute, the count only
//               ever goes down (no flapping), and zero failed requests while pods drain (graceful shutdown + Envoy)
//
// Writes docs/generated/autoscaling.json (hpa_*). Every number is a laptop number (caveat in the file).
import { EDGE, Timeline, changes, deployment, hpa, k6, kjson, kubectl, loadTenant, prom1, report, sleep } from '../src/k8s.js';

const NAME = 'ingest-api';
const CALIBRATE = process.env.AUTOSCALING_CALIBRATE === '1';
/** per-pod rate the scale-up step needs: well above what the minimum replicas carry under the target */
const HIGH = Number(process.env.HPA_HIGH_RATE ?? 900);
const LOW = Number(process.env.HPA_LOW_RATE ?? 20);

const serverP99 = (win = '30s') => prom1(`histogram_quantile(0.99, sum by (le) (rate(http_server_request_duration_seconds_bucket{service="ingest-api",route="/v1/events",method="POST"}[${win}])))`);
const podCpu = (win = '30s') => prom1(`sum(rate(container_cpu_usage_seconds_total{namespace="ep-app",pod=~"ingest-api-.*",container="ingest-api"}[${win}])) / count(kube_pod_status_ready{namespace="ep-app",pod=~"ingest-api-.*",condition="true"} == 1)`);

async function waitReplicas(want: number, timeoutMs: number) {
  const until = Date.now() + timeoutMs;
  while (Date.now() < until) {
    const d = await deployment(NAME);
    if (d.spec === want && d.ready === want) return;
    await sleep(2_000);
  }
  throw new Error(`${NAME} not at ${want} replicas: ${JSON.stringify(await deployment(NAME))}`);
}

let key = '';
beforeAll(async () => {
  key = (await loadTenant('hpa')).key;
}, 120_000);

describe('HPA on ingest-api (S7-F4, step 6a)', () => {
  it.runIf(CALIBRATE)('calibrate: per-pod CPU vs p99 on one pod', async () => {
    const h0 = await hpa(NAME);
    await kubectl('-n', 'ep-app', 'patch', 'hpa', NAME, '--type=merge', '-p', JSON.stringify({ spec: { minReplicas: 1, maxReplicas: 1 } }));
    try {
      await waitReplicas(1, 180_000);
      // idle (canary only): what a pod burns with no load, against which the target must leave room to scale down.
      // 1m windows: Prometheus scrapes every 15 s and cAdvisor less often, a 30s rate was empty half the time.
      await sleep(70_000);
      const idleCpu = await podCpu('1m');
      const steps: { rate: number; cpu_m: number | null; p99_ms: number | null; client_p99_ms: number | null; failed: number }[] = [];
      for (const rate of (process.env.CALIBRATE_RATES ?? '50,100,200,300,400,500,600,800,1000').split(',').map(Number)) {
        const run = k6(`calibrate-${rate}`, `10s:${rate},70s:${rate}`, [key]);
        await sleep(75_000);
        const cpu = await podCpu('1m');
        const p99 = await serverP99('1m');
        const s = await run.done;
        steps.push({ rate, cpu_m: cpu === null ? null : Math.round(cpu * 1000), p99_ms: p99 === null ? null : Math.round(p99 * 10_000) / 10, client_p99_ms: s.latency_ms ? Math.round(s.latency_ms['p(99)'] * 10) / 10 : null, failed: s.failed });
        console.log(JSON.stringify(steps.at(-1)));
        if ((p99 ?? 0) > 0.1 || s.failed > s.requests * 0.01) break; // well past 50 ms: enough
      }
      const crossing = steps.find((s) => (s.p99_ms ?? 0) > 50);
      const req = (await kjson('-n', 'ep-app', 'get', 'deploy', NAME)).spec.template.spec.containers[0].resources.requests.cpu as string;
      report('autoscaling', 'hpa_calibration', { pod_request_cpu: req, idle_cpu_m: idleCpu === null ? null : Math.round(idleCpu * 1000), steps, p99_crosses_50ms_at: crossing ?? null });
      expect(steps.length).toBeGreaterThan(2);
    } finally {
      await kubectl('-n', 'ep-app', 'patch', 'hpa', NAME, '--type=merge', '-p', JSON.stringify({ spec: { minReplicas: h0.min, maxReplicas: h0.max } }));
    }
  });

  it('[S7-F4.hpa-up] a load step scales ingest-api up: first new pod ready < 90 s, errors within the SLO', async () => {
    const h0 = await hpa(NAME);
    await waitReplicas(h0.min, 900_000); // a previous run may still be scaling down
    const tl = new Timeline(async () => {
      const [h, d] = await Promise.all([hpa(NAME), deployment(NAME)]);
      return { desired: h.desired, current: h.current, ready: d.ready, cpu_pct: h.cpu };
    }).start();
    const warm = 30;
    const run = k6('hpa-up', `${warm}s:${LOW},5s:${HIGH},175s:${HIGH}`, [key], { MAX_VUS: '1500' });
    const s = await run.done;
    await sleep(4_000);
    tl.stop();
    const step = warm; // the step starts 30 s into the run (the timeline started with k6)
    const firstDesired = tl.rows.find((r) => r.t >= step && r.desired > h0.min);
    const firstReady = tl.rows.find((r) => r.t >= step && r.ready > h0.min);
    const peak = Math.max(...tl.rows.map((r) => r.ready));
    const errorRate = s.requests > 0 ? s.failed / s.requests : 1;
    const out = {
      min: h0.min, max: h0.max, high_rate: HIGH, low_rate: LOW,
      hpa_reacted_s: firstDesired ? Math.round((firstDesired.t - step) * 10) / 10 : null,
      first_new_pod_ready_s: firstReady ? Math.round((firstReady.t - step) * 10) / 10 : null,
      peak_ready_replicas: peak, requests: s.requests, failed: s.failed, by_status: s.by_status, error_rate: errorRate,
      client_latency_ms: s.latency_ms, timeline: tl.rows,
    };
    report('autoscaling', 'hpa_scale_up', out);
    expect(firstReady, JSON.stringify(tl.rows.slice(-20))).toBeDefined();
    expect(out.first_new_pod_ready_s!).toBeLessThan(90);
    expect(peak).toBeGreaterThan(h0.min);
    expect(errorRate).toBeLessThanOrEqual(0.001); // ingest-availability SLO (99.9%)
  });

  it('[S7-F4.hpa-down] load back to a trickle: down after the stabilization window, one pod at a time, no flapping, zero failed requests', async () => {
    const h0 = await hpa(NAME);
    const start = (await deployment(NAME)).ready;
    expect(start, 'run after hpa-up (replicas above the minimum)').toBeGreaterThan(h0.min);
    const tl = new Timeline(async () => {
      const [h, d] = await Promise.all([hpa(NAME), deployment(NAME)]);
      return { desired: h.desired, spec: d.spec, ready: d.ready, cpu_pct: h.cpu };
    }).start();
    // 5 min window + one pod a minute + margin
    const seconds = 300 + 60 * (start - h0.min) + 90;
    const run = k6('hpa-down', `${seconds}s:${LOW}`, [key]);
    const s = await run.done;
    tl.stop();
    const specChanges = changes(tl.rows, (r) => r.spec);
    const firstDown = specChanges.find((c) => c.to < c.from);
    const upAfterDown = firstDown ? specChanges.filter((c) => c.t > firstDown.t && c.to > c.from) : [];
    const end = tl.rows.at(-1)!;
    const steps = specChanges.filter((c) => c.to < c.from).map((c) => ({ t: c.t, by: c.from - c.to }));
    report('autoscaling', 'hpa_scale_down', { from: start, to: end.spec, first_scale_down_s: firstDown?.t ?? null, steps, up_after_down: upAfterDown, requests: s.requests, failed: s.failed, by_status: s.by_status, client_latency_ms: s.latency_ms, timeline: tl.rows });
    expect(firstDown, JSON.stringify(specChanges)).toBeDefined();
    expect(firstDown!.t).toBeGreaterThanOrEqual(240); // the stabilization window (300 s) minus the load's own decay
    expect(steps.every((x) => x.by === 1)).toBe(true); // one pod at a time
    expect(upAfterDown).toEqual([]); // no flapping
    expect(end.spec).toBe(h0.min);
    expect(s.failed).toBe(0); // zero failed requests while pods drained
  });
});

void EDGE;
