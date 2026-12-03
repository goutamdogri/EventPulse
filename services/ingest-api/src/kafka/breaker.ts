// The circuit breaker moved to packages/retry (S5-F4, step 6) so the limiter and the notifier share it.
export { CircuitBreaker } from '@eventpulse/retry';
export type { BreakerOptions, BreakerState } from '@eventpulse/retry';
