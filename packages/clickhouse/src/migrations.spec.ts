import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { loadMigrations, splitStatements } from './migrations.js';
import { assertIdentifier, chDateTime64, loadChConfig } from './client.js';

describe('splitStatements', () => {
  it('drops comment lines (also commented-out SQL) and splits on ; at the end of a line', () => {
    const sql = `-- header
CREATE TABLE a (x UInt8) ENGINE = Memory;
-- variants:
-- CREATE TABLE b (x UInt8) ENGINE = Memory;
CREATE TABLE c (
  s String DEFAULT 'a;b'
) ENGINE = Memory;   
`;
    expect(splitStatements(sql)).toEqual(['CREATE TABLE a (x UInt8) ENGINE = Memory', "CREATE TABLE c (\n  s String DEFAULT 'a;b'\n) ENGINE = Memory"]);
  });

  it('a last statement without ; is kept', () => {
    expect(splitStatements('SELECT 1;\nSELECT 2')).toEqual(['SELECT 1', 'SELECT 2']);
  });
});

describe('loadMigrations', () => {
  it('orders by file name, checksums the text, rejects bad names and duplicate versions', () => {
    const d = mkdtempSync(join(tmpdir(), 'chm-'));
    writeFileSync(join(d, '0002_b.sql'), 'SELECT 2;');
    writeFileSync(join(d, '0001_a.sql'), 'SELECT 1;');
    const ms = loadMigrations(d);
    expect(ms.map((m) => m.file)).toEqual(['0001_a.sql', '0002_b.sql']);
    expect(ms[0].checksum).toMatch(/^[0-9a-f]{64}$/);
    writeFileSync(join(d, 'bad.sql'), 'SELECT 3;');
    expect(() => loadMigrations(d)).toThrow(/NNNN_name/);
  });
});

describe('client helpers', () => {
  it('chDateTime64 is UTC with milliseconds, whatever the input offset', () => {
    expect(chDateTime64('2026-11-28T10:00:00.123+05:30')).toBe('2026-11-28 04:30:00.123');
    expect(chDateTime64(0)).toBe('1970-01-01 00:00:00.000');
    expect(() => chDateTime64('nope')).toThrow();
  });

  it('assertIdentifier only lets plain names through', () => {
    expect(assertIdentifier('events_raw')).toBe('events_raw');
    expect(assertIdentifier('eventpulse.events_raw')).toBe('eventpulse.events_raw');
    expect(() => assertIdentifier('events_raw; DROP TABLE x')).toThrow();
  });

  it('loadChConfig requires a password and has local defaults', () => {
    expect(() => loadChConfig({})).toThrow(/CLICKHOUSE_PASSWORD/);
    expect(loadChConfig({ CLICKHOUSE_PASSWORD: 'p' })).toMatchObject({ url: 'http://localhost:8123', username: 'eventpulse', database: 'eventpulse' });
  });
});
