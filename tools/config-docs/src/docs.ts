// Pure parts of config-docs (unit-tested): the description comments, the recording environment, the table.

/** A documented variable: the names a comment line introduces, and its text (continuation lines joined). */
export interface Described {
  names: string[];
  text: string;
  source: string;
}

const NAME = '[A-Z][A-Z0-9_]*\\*?';
// "//   NAME   text", "//   NAME / NAME2   text", "//   NAME, NAME2   text": two or more spaces before the text
const LINE = new RegExp(`^\\s*//(\\s+)(${NAME}(?:\\s*(?:/|,)\\s*${NAME})*)(?:\\s{2,}|\\s*$)(.*)$`);

/**
 * Every variable comment of a file. A comment line whose first word is an UPPER_CASE name (or names joined by "/" or
 * ","), followed by two spaces, introduces them; the following comment lines indented deeper continue the text.
 */
export function parseDescriptions(source: string, file: string): Described[] {
  const out: Described[] = [];
  let cur: (Described & { indent: number }) | null = null;
  for (const raw of source.split('\n')) {
    const m = LINE.exec(raw);
    const isComment = /^\s*\/\//.test(raw);
    if (m && m[2].length >= 3) {
      const names = m[2].split(/\s*(?:\/|,)\s*/).filter(Boolean);
      cur = { names, text: m[3].trim(), source: file, indent: m[1].length };
      out.push(cur);
      continue;
    }
    if (cur && isComment) {
      const body = raw.replace(/^\s*\/\//, '');
      const indent = body.length - body.trimStart().length;
      if (body.trim() && indent > cur.indent) {
        cur.text = `${cur.text} ${body.trim()}`.trim();
        continue;
      }
    }
    cur = null;
  }
  return out;
}

/** The description of `name`: an exact entry first, then a wildcard entry (KAFKA_* covers KAFKA_BROKERS). */
export function describe(name: string, entries: Described[]): Described | undefined {
  const withText = entries.filter((e) => e.text.trim() !== ''); // a bare name line documents nothing
  const exact = withText.find((e) => e.names.includes(name));
  if (exact) return exact;
  return withText.find((e) => e.names.some((n) => n.endsWith('*') && name.startsWith(n.slice(0, -1))));
}

/** An environment that records every key read from it; it holds only `values` (placeholders for required keys). */
export function recordingEnv(values: Record<string, string> = {}): { env: Record<string, string | undefined>; read: Set<string> } {
  const read = new Set<string>();
  const isVar = (k: string | symbol): k is string => typeof k === 'string' && /^[A-Z][A-Z0-9_]*$/.test(k);
  const env = new Proxy({ ...values } as Record<string, string | undefined>, {
    get(t, k) {
      if (isVar(k)) read.add(k);
      return typeof k === 'string' ? t[k] : undefined;
    },
    has(t, k) {
      if (isVar(k)) read.add(k);
      return typeof k === 'string' && k in t;
    },
  });
  return { env, read };
}

/**
 * A plausible value for a variable an error named as required, so the next recording run gets past it (a missing
 * required value can stop a loader, and every read after it would go unseen). Only shapes, never real settings.
 */
export function placeholderFor(name: string): string {
  if (/^DATABASE_URL|^DIRECTORY_URL|_DSN$/.test(name)) return 'postgres://user:pass@localhost:6432/eventpulse';
  if (/_URLS$/.test(name)) return 's1=postgres://user:pass@localhost:6432/eventpulse';
  if (/_URL$/.test(name)) return 'http://localhost:1';
  if (name === 'API_KEYS') return 'placeholder-key:placeholder-tenant';
  if (/PASSWORD|SECRET|_KEY$/.test(name)) return 'placeholder-secret-placeholder-secret-0123456789';
  return 'placeholder';
}

/** UPPER_CASE names in an error message (the variables it is about). */
export const namesIn = (message: string): string[] => [...new Set(message.match(/\b[A-Z][A-Z0-9]*_[A-Z0-9_]+\b|\b(?:PORT|FAULTS)\b/g) ?? [])];

/** "# comment" lines directly above "NAME=" in a .env.example file. */
export function parseEnvExample(source: string, file: string): Described[] {
  const out: Described[] = [];
  let comment: string[] = [];
  for (const line of source.split('\n')) {
    const t = line.trim();
    if (t.startsWith('#')) {
      const c = t.replace(/^#+\s?/, '');
      if (/^-{3}/.test(c)) comment = []; // a section heading
      else comment.push(c);
      continue;
    }
    const m = /^([A-Z][A-Z0-9_]*)=/.exec(t);
    if (m) {
      if (comment.length) out.push({ names: [m[1]], text: comment.join(' ').trim(), source: file });
      comment = [];
      continue;
    }
    comment = [];
  }
  return out;
}

const SECRET = /(PASSWORD|SECRET|TOKEN|API_KEY|API_KEYS|ADMIN_KEY|_KEY$|DATABASE_URL|_DSN$)/;
export const isSecret = (name: string) => SECRET.test(name) && !/(_MS|_S|_TTL|_MAX|_NAME|_PREFIX|_POLICY)$/.test(name);

/** Conventions every service follows the same way (documented once here rather than in ten config files). */
export const CONVENTIONS: Described[] = [
  { names: ['PORT'], text: 'HTTP port: /healthz /readyz /metrics /debug/* (and the API for the APIs); defaults per service: ingest 8000, admin 8020, relay 8021, sink 8030, processor 8040 (METRICS_PORT), query 8050, rule-engine 8060, notifier 8070, tenant-migrator 8100, partition-maint 8110', source: 'convention' },
  { names: ['LOG_ENABLED'], text: 'true prints the service\'s informational logs (errors and warnings always print)', source: 'convention' },
  { names: ['SCHEMA_REGISTRY_URL'], text: 'Confluent Schema Registry (default http://localhost:8081); the services only look schema ids up, they never register (make schemas does)', source: 'convention' },
  { names: ['SCHEMA_REGISTRY_TIMEOUT_MS'], text: 'timeout of one registry request (default 2000)', source: 'convention' },
  { names: ['SCHEMA_INIT_RETRY_MAX_MS'], text: 'startup: retry the writer schema id lookup with backoff up to this (default 5000); not ready until found', source: 'convention' },
  { names: ['RETRY_AFTER_S'], text: 'Retry-After of a 503 (default 1)', source: 'convention' },
];

/** Variables every service reads through packages/lifecycle (not through its loadConfig). */
export const COMMON: Array<{ name: string; text: string }> = [
  { name: 'SHUTDOWN_DEADLINE_MS', text: 'packages/lifecycle: the whole graceful shutdown must finish within this, else exit 1 (default 25000; below Kubernetes\' terminationGracePeriodSeconds of 30 s).' },
  { name: 'SHUTDOWN_READINESS_DELAY_MS', text: 'packages/lifecycle: after readiness turns false, wait this long before the shutdown phases (default 0; off Kubernetes only: there the pod\'s preStop sleep does it).' },
  { name: 'NODE_OPTIONS', text: 'Node flags; the chart sets --max-old-space-size to 75% of the memory limit. The startup log prints the heap limit against the memory limit and warns above 85%.' },
  { name: 'LOG_LEVEL', text: 'packages/logger: trace | debug | info | warn | error | fatal | silent. Unset: info, or debug when LOG_ENABLED=true (the Stage 0-6 verbose switch). JSON lines on stdout; nothing per request or per message at info.' },
  { name: 'LOG_PRETTY', text: 'packages/logger: 1 = human-readable lines (pino-pretty) for a local terminal; never in containers.' },
  { name: 'LOG_SLOW_MS', text: 'packages/logger: an HTTP request at or above this is logged at warn (default 1000), sampled by LOG_SAMPLE_RATE.' },
  { name: 'LOG_SAMPLE_RATE', text: 'packages/logger: the share of slow requests logged (default 0.01).' },
  { name: 'SERVICE_NAME', text: 'packages/metrics + packages/logger: the service label and log field (default: the service\'s own name; a canary sets e.g. ingest-api-canary).' },
  { name: 'SERVICE_VERSION', text: 'the version label of ep_build_info and the version log field (the image sets it to its tag; default dev). SERVICE_REVISION: the git revision label.' },
  { name: 'METRICS_TENANT_LABELS', text: 'packages/metrics: on (default, the local setting) keeps the per-tenant / per-endpoint label values of the Stage 5-6 metrics that have them; off (the cloud values) folds them into __all__. Off needs HOT_RATE_SOURCE=redis for the hot-tenant detector. docs/design/observability.md.' },
  { name: 'OTEL_SDK_DISABLED', text: 'packages/telemetry: true turns tracing off entirely (the preload starts nothing).' },
  { name: 'OTEL_EXPORTER_OTLP_ENDPOINT', text: 'packages/telemetry: the OpenTelemetry collector, OTLP gRPC (default http://localhost:4317; containers: http://otel-collector:4317).' },
  { name: 'OTEL_TRACES_SAMPLER_ARG', text: 'packages/telemetry: head sampling ratio of the traces this service starts (default 0.1); a request with x-ep-trace: 1 is always traced, and a sampled parent always continues. The collector then tail-samples.' },
  { name: 'DEPLOYMENT_ENVIRONMENT', text: 'packages/telemetry: the deployment.environment resource attribute of every span (default local).' },
  { name: '<NAME>_FILE', text: 'any variable can come from a file instead (Kubernetes Secrets mounted as files): X_FILE=/path sets X to the file\'s content. Setting both X and X_FILE is a configuration error.' },
];

const esc = (s: string) => s.replace(/\|/g, '\\|');

export function renderTable(service: string, rows: Array<{ name: string; text: string; source: string; secret: boolean }>): string {
  const lines = [
    `# ${service}: configuration`,
    '',
    '<!-- GENERATED by tools/config-docs (make config-docs) from the variables loadConfig reads and the comments that',
    `     describe them. Do not edit: change the comment in the source and regenerate. make config-docs-check fails when`,
    '     this file is stale or a variable has no description. -->',
    '',
    `Every setting comes from the environment (\`node --env-file-if-exists=.env\` on a laptop, the chart's values in`,
    'Kubernetes). A missing or invalid value stops the process at startup with **exit code 78** and the full list of',
    'problems (packages/lifecycle `loadConfigOrExit`), not one error at a time.',
    '',
    `## Read by ${service}`,
    '',
    '| Variable | Secret | Description | Documented in |',
    '| --- | --- | --- | --- |',
    ...rows.map((r) => `| \`${r.name}\` | ${r.secret ? 'yes' : ''} | ${esc(r.text)} | ${r.source} |`),
    '',
    '## Every service',
    '',
    '| Variable | Description |',
    '| --- | --- |',
    ...COMMON.map((c) => `| \`${c.name}\` | ${esc(c.text)} |`),
    '',
  ];
  return lines.join('\n');
}
