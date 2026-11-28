import { UsageError, parseArgs } from './args.ts';

describe('parseArgs', () => {
  it('compare with defaults: window 1m, reference vs path-a, tolerance 1e-9', () => {
    expect(parseArgs(['compare', '--tenant', 'acme', '--from', '2026-11-28T10:00:00Z', '--to', '2026-11-28T11:00:00Z'])).toEqual({
      cmd: 'compare', tenant: 'acme', window: '1m', windows: ['1m', '1h', '5m_s1m'], pathBForm: 'final', from: new Date('2026-11-28T10:00:00Z'), to: new Date('2026-11-28T11:00:00Z'),
      left: 'reference', right: 'path-a', types: [], tolerance: 1e-9, limit: 50, json: false,
    });
  });

  it('a time without a zone is UTC, an offset is honored', () => {
    const a = parseArgs(['compare', '--tenant', 't', '--from', '2026-11-28T10:00', '--to', '2026-11-28T18:30:00+05:30']);
    expect(a.cmd === 'compare' && [a.from.toISOString(), a.to.toISOString()]).toEqual(['2026-11-28T10:00:00.000Z', '2026-11-28T13:00:00.000Z']);
  });

  it('types, window, sources, json', () => {
    const a = parseArgs(['compare', '--tenant', 't', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z', '--window', '5m', '--types', 'a, b', '--left', 'path-a', '--right', 'reference', '--json']);
    expect(a).toMatchObject({ window: '5m', types: ['a', 'b'], left: 'path-a', right: 'reference', json: true });
  });

  it.each([
    [['compare', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z'], /--tenant/],
    [['compare', '--tenant', 't', '--from', '2026-11-28T11:00Z', '--to', '2026-11-28T10:00Z'], /before/],
    [['compare', '--tenant', 't', '--from', 'nope', '--to', '2026-11-28T10:00Z'], /not a date-time/],
    [['compare', '--tenant', 't', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z', '--right', 'path-z'], /unknown source/],
    [['compare', '--tenant', 't', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z', '--right', 'reference'], /same source/],
    [['compare', '--tenant', 't', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z', '--wat', '1'], /unknown flag/],
    [['compare', '--tenant'], /needs a value/],
    [['frobnicate'], /unknown command/],
  ])('rejects %j', (argv, msg) => {
    expect(() => parseArgs(argv as string[])).toThrow(UsageError);
    expect(() => parseArgs(argv as string[])).toThrow(msg);
  });

  it('compare-all: every spec, reference vs path-b by default; --windows and --form', () => {
    const a = parseArgs(['compare-all', '--tenant', 't', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z']);
    expect(a).toMatchObject({ cmd: 'compare-all', windows: ['1m', '1h', '5m_s1m'], left: 'reference', right: 'path-b', pathBForm: 'final' });
    const b = parseArgs(['compare-all', '--tenant', 't', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z', '--windows', '1m,5m', '--form', 'argmax']);
    expect(b).toMatchObject({ windows: ['1m', '5m'], pathBForm: 'argmax' });
    expect(() => parseArgs(['compare-all', '--tenant', 't', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z', '--window', '1m'])).toThrow(/--windows/);
    expect(() => parseArgs(['compare', '--tenant', 't', '--from', '2026-11-28T10:00Z', '--to', '2026-11-28T11:00Z', '--form', 'x'])).toThrow(/--form/);
  });

  it('backfill-path-a and help', () => {
    expect(parseArgs(['backfill-path-a'])).toEqual({ cmd: 'backfill-path-a', force: false });
    expect(parseArgs(['backfill-path-a', '--force'])).toEqual({ cmd: 'backfill-path-a', force: true });
    expect(parseArgs([])).toEqual({ cmd: 'help' });
  });
});
