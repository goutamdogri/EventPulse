// Configuration through the environment (Stage 7 step 1b, S7-F1).
//
//   configError(msg)          a configuration error. Outside a collection it throws (unchanged behaviour: unit tests
//                             and libraries see the first error). Inside collectConfigErrors() it is recorded and
//                             RETURNS, so loading goes on and every later error is found too. Typed `never` so it can
//                             stand where a `throw` stood; the value after it is meaningless and the collected run is
//                             only used for its error list.
//   collectConfigErrors(fn)   runs fn, returns { value } or { errors: [...] } (every configError, plus the error that
//                             stopped it when one did)
//   loadConfigOrExit(...)     what a service's main() calls: *_FILE secrets first, then the collected load; on any
//                             error prints them all and exits 78 (EX_CONFIG, sysexits.h): a configuration error, not a
//                             crash, so an orchestrator's logs say what to fix and a restart loop is obvious
//   applySecretFiles(env)     X_FILE=/path  ->  X = the file's content (trimmed): Kubernetes Secrets mounted as files.
//                             Setting both X and X_FILE is an error. Works for every variable (DATABASE_URL_FILE,
//                             ADMIN_API_KEY_FILE, CLICKHOUSE_PASSWORD_FILE, ...).
//
// The collector lives on globalThis (one per process), so every package's configError reports into the same list
// whichever copy of this module it loaded.
import { readFileSync } from 'node:fs';
import { getLogger } from '@eventpulse/logger';

export const EX_CONFIG = 78;

type Env = Record<string, string | undefined>;
const KEY = Symbol.for('eventpulse.lifecycle.configErrors');
type Holder = { [KEY]?: string[] };

export class ConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ConfigError';
  }
}

export function configError(message: string): never {
  const list = (globalThis as Holder)[KEY];
  if (!list) throw new ConfigError(message);
  list.push(message);
  return undefined as never;
}

export type Collected<T> = { value: T; errors?: undefined } | { value?: undefined; errors: string[] };

export function collectConfigErrors<T>(fn: () => T): Collected<T> {
  const holder = globalThis as Holder;
  const outer = holder[KEY];
  const list: string[] = [];
  holder[KEY] = list;
  try {
    const value = fn();
    return list.length ? { errors: list } : { value };
  } catch (e) {
    // A validator's own throw (not converted to configError) is an error to report. A TypeError after a recorded
    // error is its consequence (an undefined value read, an empty URL parsed) and is not reported on top of it.
    const msg = (e as Error).message;
    if (list.length === 0 || !(e instanceof TypeError)) list.push(msg);
    return { errors: list };
  } finally {
    if (outer) holder[KEY] = outer;
    else delete holder[KEY];
  }
}

/**
 * Settings whose own name ends in _FILE: a path the service reads itself, not "<base> from a file". Without this,
 * REDIS_RINGS_FILE (the rings seed, set by the image) became REDIS_RINGS = the JSON, and the service refused to start
 * (found on Kubernetes, Stage 7 step 3b).
 */
export const PATH_SETTINGS: ReadonlySet<string> = new Set(['REDIS_RINGS_FILE']);

export function applySecretFiles(env: Env = process.env, read: (path: string) => string = (p) => readFileSync(p, 'utf8')): string[] {
  const errors: string[] = [];
  for (const [k, path] of Object.entries(env)) {
    if (!k.endsWith('_FILE') || !path || PATH_SETTINGS.has(k)) continue;
    const base = k.slice(0, -'_FILE'.length);
    if (!/^[A-Z][A-Z0-9_]*$/.test(base)) continue;
    if (env[base] !== undefined && env[base] !== '') {
      errors.push(`${base} and ${k} are both set: use one`);
      continue;
    }
    try {
      env[base] = read(path).trim();
    } catch (e) {
      errors.push(`${k}: cannot read ${path} (${(e as NodeJS.ErrnoException).code ?? (e as Error).message})`);
    }
  }
  return errors;
}

export interface LoadOptions {
  env?: Env;
  exit?: (code: number) => never;
  error?: (s: string) => void;
}

/** Secret files, then the collected load. Returns the config, or prints every error and exits 78. */
export function loadConfigOrExit<T>(service: string, load: (env: Env) => T, o: LoadOptions = {}): T {
  const env = o.env ?? process.env;
  const exit = o.exit ?? ((code: number) => process.exit(code));
  const fileErrors = applySecretFiles(env);
  const r = collectConfigErrors(() => load(env));
  const errors = [...fileErrors, ...(r.errors ?? [])];
  if (errors.length === 0) return r.value as T;
  const text = `[${service}] configuration error${errors.length > 1 ? 's' : ''} (${errors.length}), exiting ${EX_CONFIG}:\n${errors.map((e) => `  - ${e}`).join('\n')}`;
  if (o.error) o.error(text);
  else getLogger().fatal({ config_errors: errors, exit_code: EX_CONFIG }, text);
  return exit(EX_CONFIG);
}
