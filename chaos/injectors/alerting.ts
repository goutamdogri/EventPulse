// alert-misroute (I12) and alert-style (I14).
//   alert-misroute  the live Alertmanager config (secret alertmanager-kps-alertmanager, which the operator reloads)
//                   with every route to `from` (default pager) sent to `to` (default blackhole): pages are evaluated
//                   but nobody is told. Revert: the secret's data before. Only the deadman (Watchdog) still works,
//                   which is the point. A `helmfile apply` also restores it.
//   alert-style     a PrometheusRule of cause-based alerts (chaos/alert-styles/<style>.yaml) next to the symptom-based
//                   SLO alerts, labelled severity=none + style=cause: they fire into ALERTS but route nowhere, so a
//                   run can compare which style fired and when. Revert: delete the rule.
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parse, stringify } from 'yaml';
import { kjson, kubectl, kubectlIn, ROOT } from './kube.ts';
import { type Injector, oneOf, RUN_LABEL, str } from './types.ts';

/** every route (recursively) with receiver `from` now goes to `to` (pure) */
export function misroute(config: any, from: string, to: string): { config: any; changed: number } {
  const c = structuredClone(config);
  if (!(c.receivers ?? []).some((r: any) => r.name === to)) throw new Error(`no receiver "${to}" in the Alertmanager config`);
  let changed = 0;
  const walk = (r: any) => {
    if (!r) return;
    if (r.receiver === from) {
      r.receiver = to;
      changed++;
    }
    for (const x of r.routes ?? []) walk(x);
  };
  walk(c.route);
  return { config: c, changed };
}

export const alertMisroute: Injector = {
  name: 'alert-misroute',
  summary: 'route the pages to a receiver nobody reads (live Alertmanager config); revert: the config before',
  envs: ['local', 'cloud'],
  check: () => [],
  scope: (p) => ({ namespaces: [str(p, 'ns') ?? 'ep-observability'], clusterWide: true }),
  async apply(ctx, p, register) {
    // ns / secret: the self-test points them at a copy in ep-chaos-test
    const ns = str(p, 'ns') ?? 'ep-observability';
    const name = str(p, 'secret') ?? 'alertmanager-kps-alertmanager';
    const s = await kjson(ctx.kubeContext, '-n', ns, 'get', 'secret', name);
    const key = Object.keys(s.data).find((k) => k.endsWith('.yaml'))!;
    const { config, changed } = misroute(parse(Buffer.from(s.data[key], 'base64').toString('utf8')), str(p, 'from') ?? 'pager', str(p, 'to') ?? 'blackhole');
    if (changed === 0) throw new Error(`no route uses receiver ${str(p, 'from') ?? 'pager'}`);
    await register({ kind: 'secret-data', ns, name, data: s.data });
    await kubectl(ctx.kubeContext, '-n', ns, 'patch', 'secret', name, '--type', 'merge', '-p', JSON.stringify({ data: { [key]: Buffer.from(stringify(config)).toString('base64') } }));
    return `${changed} route(s) ${str(p, 'from') ?? 'pager'} -> ${str(p, 'to') ?? 'blackhole'} in ${ns}/${name}`;
  },
};

export const alertStyle: Injector = {
  name: 'alert-style',
  summary: 'add a set of cause-based alert rules (severity none) to compare with the SLO burn-rate alerts',
  envs: ['local', 'cloud'],
  check: (p) => oneOf(p, 'style', ['cause']),
  scope: () => ({ namespaces: ['ep-observability'] }),
  async apply(ctx, p, register) {
    const doc = parse(readFileSync(resolve(ROOT, `chaos/alert-styles/${p.style}.yaml`), 'utf8'));
    doc.metadata.labels = { ...doc.metadata.labels, [RUN_LABEL]: ctx.run };
    await register({ kind: 'delete', ns: 'ep-observability', resource: `prometheusrule/${doc.metadata.name}` });
    await kubectlIn(ctx.kubeContext, JSON.stringify(doc), '-n', 'ep-observability', 'apply', '-f', '-');
    return `PrometheusRule ep-observability/${doc.metadata.name} (${doc.spec.groups[0].rules.length} ${p.style}-based alerts)`;
  },
};
