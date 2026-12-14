import type { SubscribeSpec } from '../../realtime/transport';

/** The live alerts channel (protocol §4.5). The shell holds it while signed in: the firing banner shows on every view. */
export const ALERTS_SPEC: SubscribeSpec = { id: 'alerts', channel: 'alerts' };
