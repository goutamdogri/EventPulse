// @eventpulse/realtime-protocol (Stage 9): the wire protocol of services/realtime-gateway, shared with the dashboard.
// Browser-safe: no Node APIs. Documented in docs/realtime-protocol.md; a close-out test checks every code here is
// documented there.
//
// Step 0 fixes the names, codes and limits. The frame types and their validation are added by the steps that
// introduce them (docs/plans/stage-9-server-build-plan.md): auth and subscribe (1), snapshot / update (2),
// sequencing, resume and resync (5), status (6), alerts and usage channels (7, 10).

export * from './codes.js';
export * from './limits.js';
export * from './paths.js';
export * from './frames.js';
export * from './sequence.js';
export * from './status.js';
