import { CircuitBreaker } from './breaker.js';

describe('CircuitBreaker', () => {
  let t = 0;
  const mk = (failures = 3, cooldown = 1000) => new CircuitBreaker(failures, cooldown, () => t);
  beforeEach(() => (t = 0));

  it('stays closed below the failure threshold, success resets the count', () => {
    const b = mk();
    b.onFailure();
    b.onFailure();
    expect(b.state()).toBe('closed');
    b.onSuccess();
    b.onFailure();
    b.onFailure();
    expect(b.state()).toBe('closed');
  });

  it('opens after N consecutive failures and rejects during the cooldown', () => {
    const b = mk();
    for (let i = 0; i < 3; i++) b.onFailure();
    expect(b.state()).toBe('open');
    expect(b.tryAcquire()).toBe(false);
    t = 999;
    expect(b.tryAcquire()).toBe(false);
  });

  it('after the cooldown lets exactly one probe through; probe success closes it', () => {
    const b = mk();
    for (let i = 0; i < 3; i++) b.onFailure();
    t = 1000;
    expect(b.state()).toBe('half-open');
    expect(b.tryAcquire()).toBe(true); // the probe
    expect(b.tryAcquire()).toBe(false); // everyone else still rejected
    b.onSuccess();
    expect(b.state()).toBe('closed');
    expect(b.tryAcquire()).toBe(true);
  });

  it('probe failure opens it again for a new cooldown', () => {
    const b = mk();
    for (let i = 0; i < 3; i++) b.onFailure();
    t = 1000;
    expect(b.tryAcquire()).toBe(true);
    b.onFailure();
    expect(b.state()).toBe('open');
    t = 1999;
    expect(b.tryAcquire()).toBe(false);
    t = 2000;
    expect(b.tryAcquire()).toBe(true);
  });

  it('failures = 0 disables it', () => {
    const b = mk(0);
    for (let i = 0; i < 100; i++) b.onFailure();
    expect(b.state()).toBe('closed');
    expect(b.tryAcquire()).toBe(true);
  });

  it('forceOpen opens at once and restarts the cooldown; no-op when disabled', () => {
    let t = 0;
    const b = new CircuitBreaker(3, 1000, () => t);
    b.forceOpen();
    expect(b.state()).toBe('open');
    t = 900;
    b.forceOpen(); // still down: cooldown restarts
    t = 1500;
    expect(b.state()).toBe('open');
    t = 1900;
    expect(b.state()).toBe('half-open');
    const off = new CircuitBreaker(0, 1000);
    off.forceOpen();
    expect(off.state()).toBe('closed');
  });

  it('S5-F4: error-rate rule: > 50 % failures in the window (with enough calls) opens it, below does not', () => {
    const b = new CircuitBreaker(100, 1000, () => t, { errorRate: { threshold: 0.5, windowMs: 10_000, minCalls: 10 } });
    for (let i = 0; i < 5; i++) b.onSuccess();
    for (let i = 0; i < 4; i++) b.onFailure(); // 4 / 9: too few calls, and below 50 %
    expect(b.state()).toBe('closed');
    b.onFailure(); // 5 / 10 = 50 %: not above
    expect(b.state()).toBe('closed');
    b.onFailure(); // 6 / 11
    expect(b.state()).toBe('open');
  });

  it('S5-F4: the error-rate window slides: old failures age out', () => {
    const b = new CircuitBreaker(100, 1000, () => t, { errorRate: { threshold: 0.5, windowMs: 10_000, minCalls: 4 } });
    b.onFailure();
    b.onFailure();
    b.onFailure(); // 3 failures, 3 calls < minCalls
    t = 11_000; // all aged out
    b.onSuccess();
    b.onSuccess();
    b.onFailure();
    b.onFailure(); // 2 / 4 = 50 %: not above
    expect(b.state()).toBe('closed');
    expect(b.errorRate()).toBe(0.5);
  });

  it('S5-F4: onStateChange reports every transition once', () => {
    const seen: string[] = [];
    const b = new CircuitBreaker(2, 1000, () => t, { onStateChange: (s) => seen.push(s) });
    b.onFailure();
    b.onFailure(); // open
    t = 1000;
    expect(b.tryAcquire()).toBe(true); // half-open probe
    expect(b.tryAcquire()).toBe(false);
    b.onSuccess(); // closed
    expect(seen).toEqual(['open', 'half-open', 'closed']);
  });

  it('S5-F8: a failed half-open probe doubles the cooldown up to maxCooldownMs; a success resets it; halfOpenAt', () => {
    t = 0;
    const b = new CircuitBreaker(1, 1_000, () => t, { maxCooldownMs: 3_000 });
    expect(b.halfOpenAt).toBeNull();
    b.onFailure(); // open at 0, half-open at 1000
    expect(b.halfOpenAt).toBe(1_000);
    t = 1_000;
    expect(b.tryAcquire()).toBe(true);
    b.onFailure(); // probe failed at 1000: cooldown 2000
    expect([b.currentCooldownMs, b.halfOpenAt]).toEqual([2_000, 3_000]);
    t = 3_000;
    b.tryAcquire();
    b.onFailure(); // 4000 -> capped at 3000
    expect(b.currentCooldownMs).toBe(3_000);
    t = 6_000;
    b.tryAcquire();
    b.onSuccess();
    expect([b.state(), b.currentCooldownMs, b.halfOpenAt]).toEqual(['closed', 1_000, null]);
  });
});
