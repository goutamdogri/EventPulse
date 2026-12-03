// S5-F3 (step 5): the reference client retry rule for POST /v1/events, as a k6 helper (used by step 7 and R14).
//
//   429 / 503 / 409 / network error -> wait Retry-After (seconds; 1 if absent) + full jitter up to 1 s, retry,
//                                     at most maxRetries times, with the SAME body (same event_id) and headers
//   413 / 400 / 401 / 422           -> never retried (they fail the same way)
//
//   import { postWithRetry } from "../lib/retry-after.js";
//   const r = postWithRetry(url, body, params, { maxRetries: 3 });
//   // r.res: the last response; r.attempts; r.waitedS: total seconds slept
import http from "k6/http";
import { sleep } from "k6";

export const RETRYABLE = [409, 429, 503];

/** Seconds to wait before the next attempt: Retry-After (delta-seconds) + uniform jitter in [0, jitterS). */
export function retryDelayS(res, jitterS = 1, rand = Math.random) {
  const h = res && res.headers ? res.headers["Retry-After"] : undefined;
  const base = h !== undefined && /^\d+$/.test(String(h)) ? Number(h) : 1;
  return base + rand() * jitterS;
}

export function isRetryable(res) {
  return !res || res.status === 0 || RETRYABLE.includes(res.status);
}

export function postWithRetry(url, body, params, opts = {}) {
  const maxRetries = opts.maxRetries ?? 3;
  const jitterS = opts.jitterS ?? 1;
  let attempts = 0;
  let waitedS = 0;
  let res;
  for (;;) {
    res = http.post(url, body, params);
    attempts++;
    if (!isRetryable(res) || attempts > maxRetries) break;
    const d = retryDelayS(res, jitterS);
    waitedS += d;
    sleep(d);
  }
  return { res, attempts, waitedS };
}
