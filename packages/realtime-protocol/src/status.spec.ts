import { ClockOffset, dataAgeS, uiState } from './status.js';

const base = { now: 100_000, sinceLastFrameMs: 1000, heartbeatMs: 15_000, pipeline: 'live' as const, newestDts: 98_000 };

describe('uiState', () => {
  it('live: pipeline live, recent data', () => {
    expect(uiState(base)).toBe('live');
  });
  it('offline: no frame for more than 2 x heartbeat, whatever the last status said', () => {
    expect(uiState({ ...base, sinceLastFrameMs: 30_000 })).toBe('live');
    expect(uiState({ ...base, sinceLastFrameMs: 30_001 })).toBe('offline');
    expect(uiState({ ...base, sinceLastFrameMs: 30_001, pipeline: 'stalled' })).toBe('offline');
  });
  it('pipeline stalled / lagging / unknown (or no status yet) win over the data age', () => {
    expect(uiState({ ...base, pipeline: 'stalled' })).toBe('stalled');
    expect(uiState({ ...base, pipeline: 'lagging' })).toBe('lagging');
    expect(uiState({ ...base, pipeline: 'unknown' })).toBe('unknown');
    expect(uiState({ ...base, pipeline: undefined })).toBe('unknown');
  });
  it('stale: live pipeline but data older than 2 x the 5 s SLO; idle instead means no new data', () => {
    expect(uiState({ ...base, newestDts: 90_000 })).toBe('live'); // exactly 10 s
    expect(uiState({ ...base, newestDts: 89_999 })).toBe('stale');
    expect(uiState({ ...base, newestDts: 10_000, idle: true })).toBe('no_new_data');
  });
  it('no data at all: not stale', () => {
    expect(uiState({ ...base, newestDts: undefined })).toBe('live');
  });
});

describe('dataAgeS and ClockOffset', () => {
  it('data age never negative', () => {
    expect(dataAgeS(10_000, 7_500)).toBe(2.5);
    expect(dataAgeS(10_000, 12_000)).toBe(0);
  });
  it('offset: the sample with the least delay (max of ts - receivedAt)', () => {
    const c = new ClockOffset(3);
    expect(c.offset).toBe(0);
    // gateway clock is 5000 ms ahead; delays 40, 10, 200 ms
    c.observe(15_000, 10_040);
    c.observe(16_000, 11_010);
    c.observe(17_000, 12_200);
    expect(c.offset).toBe(4990);
    c.observe(18_000, 13_100);
    c.observe(19_000, 14_100); // the 10 ms sample slides out (keep 3)
    expect(c.offset).toBe(4900);
    c.observe(NaN, 1);
    expect(c.offset).toBe(4900);
  });
});
