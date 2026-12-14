import { TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import type { SubscribeSpec } from '../../realtime/transport';

// The Overview's two subscriptions (plan step 4): the busiest 8 types with `__other__`, and `__total__` on its own
// (protocol §4.6: `top` carries the top types and `__other__`, never `__total__`).

export const TOP_N = 8;

export const OVERVIEW_TOP: SubscribeSpec = {
  id: 'ov-top',
  channel: 'aggregates',
  metric: 'count',
  window: '1m',
  types: ['*'],
  top: TOP_N,
};

export const OVERVIEW_TOTAL: SubscribeSpec = {
  id: 'ov-total',
  channel: 'aggregates',
  metric: 'count',
  window: '1m',
  types: [TOTAL_TYPE],
};

/** The chart shows the last hour; the gateway keeps 60 one-minute windows. */
export const SPAN_MS = 60 * 60_000;
export const WINDOW_MS = 60_000;
