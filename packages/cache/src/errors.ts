/** The origin load failed or timed out, and no stale entry could be served. Callers usually answer 503. */
export class CacheOriginError extends Error {
  constructor(
    readonly cache: string,
    readonly key: string,
    message: string,
    readonly timedOut: boolean,
    readonly cause?: unknown,
  ) {
    super(`cache ${cache}: ${message}`);
    this.name = 'CacheOriginError';
  }
}

/** Every origin slot was busy for originQueueTimeoutMs (L2 down + a miss storm). Callers answer 503. */
export class CacheOverloadError extends Error {
  constructor(readonly cache: string, message: string) {
    super(`cache ${cache}: ${message}`);
    this.name = 'CacheOverloadError';
  }
}
