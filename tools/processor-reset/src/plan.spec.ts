import { UsageError, parseArgs, planBackfill, settingsFromEnv } from './plan.ts';

const H = 3_600_000;
const s = { maxWindowMs: H, allowedLatenessMs: 120_000, outOfOrdernessMs: 10_000 };

describe('processor-reset backfill', () => {
  it('parses the range (UTC without a zone) and defaults', () => {
    expect(parseArgs(['backfill', '--from', '2026-11-28T10:00', '--to', '2026-11-28T11:00'])).toEqual({
      cmd: 'backfill', from: Date.parse('2026-11-28T10:00Z'), to: Date.parse('2026-11-28T11:00Z'), marginMs: 0, quietMs: 15_000, timeoutMs: 1_800_000, port: 8049, force: false, dryRun: false,
    });
    expect(parseArgs([])).toEqual({ cmd: 'help' });
  });

  it.each([
    [['backfill', '--to', '2026-11-28T11:00Z'], /--from/],
    [['backfill', '--from', '2026-11-28T11:00Z', '--to', '2026-11-28T10:00Z'], /before/],
    [['backfill', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z', '--x', '1'], /unknown flag/],
    [['frob'], /unknown command/],
  ])('rejects %j', (argv, msg) => {
    expect(() => parseArgs(argv as string[])).toThrow(UsageError);
    expect(() => parseArgs(argv as string[])).toThrow(msg);
  });

  it('plan: starts a horizon + out-of-orderness before FROM, exits at TO + largest window + lateness, own group', () => {
    const a = parseArgs(['backfill', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z']) as any;
    const now = Date.parse('2026-11-29T00:00Z');
    const p = planBackfill(a, s, now);
    expect(p.startAt).toBe(a.from - H - 120_000 - 10_000);
    expect(p.exitAfter).toBe(a.to + H + 120_000);
    expect(p.groupId).toMatch(/^processor-backfill-20261128T100000Z-20261128T110000Z-\d+$/);
    expect(p.env).toMatchObject({ PROCESSOR_START: 'timestamp', BACKFILL_FROM: '2026-11-28T10:00:00.000Z', BACKFILL_TO: '2026-11-28T11:00:00.000Z', EARLY_EMIT: 'false', CONSUMER_GROUP_ID: p.groupId });
  });

  it('plan: refuses a range that is not settled yet unless --force', () => {
    const a = parseArgs(['backfill', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z']) as any;
    const tooSoon = a.to + H; // the 1h window ending at 12:00 is still within its lateness
    expect(() => planBackfill(a, s, tooSoon)).toThrow(/not settled/);
    expect(planBackfill({ ...a, force: true }, s, tooSoon).exitAfter).toBe(a.to + H + 120_000);
  });

  it('inspect / reset: processor id, --force, --recent-ms', () => {
    expect(parseArgs(['reset', '--processor-id', 'p-1', '--force'])).toEqual({ cmd: 'reset', processorId: 'p-1', force: true, recentMs: 15_000, json: false });
    expect(parseArgs(['inspect', '--json'])).toMatchObject({ cmd: 'inspect', json: true, force: false });
    expect(() => parseArgs(['reset', '--processor-id', 'bad id'])).toThrow(/processor-id/);
    expect(() => parseArgs(['reset', '--from', 'x'])).toThrow(/unknown flag/);
  });

  it('settings from the processor env', () => {
    expect(settingsFromEnv({})).toEqual(s);
    expect(settingsFromEnv({ PROCESSOR_WINDOWS: '1m:60000:60000', ALLOWED_LATENESS_MS: '0', OUT_OF_ORDERNESS_MS: '5' })).toEqual({ maxWindowMs: 60_000, allowedLatenessMs: 0, outOfOrdernessMs: 5 });
  });
});
