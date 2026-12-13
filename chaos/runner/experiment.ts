// Experiment files (Stage 7 step 10.1): chaos/experiments/<id>.yaml, checked against chaos/schema/experiment.schema.json
// and then semantically (`chaos validate`): file name = id, injection times inside the run, every injector's own
// parameter check, every fault inside the blast radius.
import { readdirSync, readFileSync } from 'node:fs';
import { basename, resolve } from 'node:path';
import { Ajv } from 'ajv';
import { parse } from 'yaml';
import { INJECTORS } from '../injectors/registry.ts';
import type { Params } from '../injectors/types.ts';
import schema from '../schema/experiment.schema.json' with { type: 'json' };
import { blastRadiusErrors } from './safety.ts';

export const CHAOS = resolve(import.meta.dirname, '..');
export const EXPERIMENTS = resolve(CHAOS, 'experiments');

export interface Check {
  name: string;
  promql: string;
  max?: number;
  min?: number;
  missing?: 'ok' | 'fail';
}
export interface Inject extends Params {
  at: string;
  action: string;
  duration?: string;
}
export interface Experiment {
  id: string;
  title: string;
  status: 'not-run' | 'ready' | 'run';
  prd?: string;
  hypothesis: string;
  environments?: ('local' | 'cloud')[];
  steady_state: Check[];
  load?: { k6?: string; rate: number; duration: string } | null;
  duration?: string;
  blast_radius: { namespaces: string[]; selector?: string; max_pods?: number; max_nodes?: number; cluster_wide?: boolean };
  inject: Inject[];
  abort: { name?: string; promql: string; for?: string }[];
  expect: { alerts: string[]; no_alerts?: string[]; recover_within: string; recover_window?: string; audit: 'reconciles' | 'loss-expected' | 'none'; aborts?: boolean };
  slos?: string[];
  record?: (string | { name: string; promql: string })[];
  notes?: string;
  fixes?: { what: string; commit?: string }[];
}

/** "90s" -> 90; "250ms" -> 0.25; "2m" -> 120; "1h" -> 3600 */
export function seconds(d: string): number {
  const m = /^([0-9]+)(ms|s|m|h)$/.exec(d);
  if (!m) throw new Error(`bad duration "${d}"`);
  const v = Number(m[1]);
  return m[2] === 'ms' ? v / 1000 : m[2] === 's' ? v : m[2] === 'm' ? v * 60 : v * 3600;
}
/** the experiment's length: its load's duration, else `duration` */
export const lengthS = (e: Experiment): number => seconds(e.load?.duration ?? e.duration ?? '0s');

const ajv = new Ajv({ allErrors: true, strict: false });
const validateSchema = ajv.compile(schema);

export function validate(e: unknown, file?: string): string[] {
  if (!validateSchema(e)) return (validateSchema.errors ?? []).map((x) => `${x.instancePath || '/'} ${x.message}${x.params && 'allowedValues' in x.params ? ` (${(x.params.allowedValues as string[]).join(', ')})` : ''}`);
  const x = e as unknown as Experiment;
  const errs: string[] = [];
  if (file && basename(file, '.yaml') !== x.id) errs.push(`file name ${basename(file)} must be ${x.id}.yaml`);
  if (x.prd && !x.id.startsWith(`${x.prd}-`)) errs.push(`id ${x.id} must start with its prd ${x.prd}-`);
  const len = lengthS(x);
  if (len === 0) errs.push('a run needs load.duration or duration');
  x.inject.forEach((i, n) => {
    const inj = INJECTORS[i.action];
    if (seconds(i.at) >= len) errs.push(`inject[${n}] at ${i.at} is not inside the run (${len} s)`);
    if (i.duration && seconds(i.at) + seconds(i.duration) > len) errs.push(`inject[${n}] lasts past the end of the run`);
    const { at: _a, action: _b, duration: _c, ...params } = i;
    for (const m of inj.check(params)) errs.push(`inject[${n}] ${i.action}: ${m}`);
    if (x.environments && !x.environments.some((env) => inj.envs.includes(env))) errs.push(`inject[${n}] ${i.action} runs only in ${inj.envs.join(', ')}`);
  });
  if (errs.length === 0) errs.push(...blastRadiusErrors(x));
  if (x.expect.recover_window && seconds(x.expect.recover_window) > seconds(x.expect.recover_within)) errs.push('expect.recover_window is longer than recover_within');
  return errs;
}

export function load(file: string): Experiment {
  const e = parse(readFileSync(file, 'utf8')) as Experiment;
  const errs = validate(e, file);
  if (errs.length) throw new Error(`${basename(file)}:\n  ${errs.join('\n  ')}`);
  return e;
}
export const files = (): string[] =>
  readdirSync(EXPERIMENTS)
    .filter((f) => f.endsWith('.yaml'))
    .sort((a, b) => a.localeCompare(b, 'en', { numeric: true }))
    .map((f) => resolve(EXPERIMENTS, f));
export function byId(id: string): string {
  const f = files().find((x) => basename(x, '.yaml') === id);
  if (!f) throw new Error(`no experiment ${id} in chaos/experiments (chaos list)`);
  return f;
}
