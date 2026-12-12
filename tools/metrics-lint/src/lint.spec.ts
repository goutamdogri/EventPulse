import { lint, parseExposition } from './lint.ts';
import type { Allowlist } from './lint.ts';

const allowlist: Allowlist = {
  forbidden: ['tenant', 'endpoint', 'path'],
  seriesBudget: 10,
  allow: [
    { metric: 'ep_ratelimit_requests_total', label: 'tenant', local: 3, cloud: 1, why: 'test' },
    { metric: 'ep_lat_seconds', label: 'tenant', local: 3, cloud: 1, why: 'test' },
  ],
};

const text = (tenants: string[]) =>
  [
    '# TYPE ep_ratelimit_requests_total counter',
    ...tenants.map((t) => `ep_ratelimit_requests_total{tenant="${t}",decision="allowed"} 1`),
    '# TYPE ep_lat_seconds histogram',
    ...tenants.flatMap((t) => [`ep_lat_seconds_bucket{le="0.05",tenant="${t}"} 1`, `ep_lat_seconds_sum{tenant="${t}"} 0.1`, `ep_lat_seconds_count{tenant="${t}"} 1`]),
  ].join('\n');

describe('cardinality guard', () => {
  it('histogram samples belong to their family; labels with escaped quotes parse', () => {
    const s = parseExposition('# TYPE h histogram\nh_bucket{le="1",x="a\\"b"} 1\nh_count 1\n');
    expect(s.map((x) => x.family)).toEqual(['h', 'h']);
    expect(s[0].labels).toEqual({ le: '1', x: 'a\\"b' });
  });

  it('OpenMetrics: an exemplar is not a label; counters keep their _total sample name; # EOF is ignored', () => {
    const s = parseExposition('# TYPE h histogram\nh_bucket{le="0.05",service="a"} 3 # {trace_id="abc"} 0.01 1.7e9\n# TYPE c counter\nc_total{service="a"} 2\n# EOF\n');
    expect(s).toEqual([{ family: 'h', labels: { le: '0.05', service: 'a' } }, { family: 'c_total', labels: { service: 'a' } }]);
  });

  it('allow-listed tenant labels within the local cap pass; past the cap fail', () => {
    expect(lint(text(['a', 'b']), allowlist, 'local').violations).toEqual([]);
    const r = lint(text(['a', 'b', 'c', 'd']), { ...allowlist, seriesBudget: 100 }, 'local');
    expect(r.violations.map((v) => v.kind)).toEqual(['over_cap', 'over_cap']);
  });

  it('cloud profile: one value (__all__) only', () => {
    expect(lint(text(['__all__']), allowlist, 'cloud').violations).toEqual([]);
    expect(lint(text(['a', 'b']), allowlist, 'cloud').violations.map((v) => v.metric)).toEqual(['ep_ratelimit_requests_total', 'ep_lat_seconds']);
  });

  it('a forbidden label on a metric not on the allow-list fails; the series budget is enforced', () => {
    const r = lint('# TYPE http_x counter\nhttp_x{path="/v1/events/123"} 1\n', allowlist, 'local');
    expect(r.violations).toMatchObject([{ kind: 'forbidden_label', metric: 'http_x', label: 'path' }]);
    const many = Array.from({ length: 11 }, (_, i) => `m{i="${i}"} 1`).join('\n');
    expect(lint(many, allowlist, 'local').violations).toMatchObject([{ kind: 'over_budget' }]);
  });
});
