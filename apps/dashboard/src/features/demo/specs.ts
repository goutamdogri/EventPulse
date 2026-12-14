import type { SubscribeSpec } from '../../realtime/transport';

/** The signed-in tenant's usage channel (protocol §4.7); watched tenants get their own on their own connection. */
export const USAGE_SPEC: SubscribeSpec = { id: 'usage', channel: 'usage' };
