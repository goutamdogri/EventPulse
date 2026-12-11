// HTTP paths of the realtime surface. The edge (step 8) routes the /v1/realtime/ prefix to the gateways, except the
// ticket endpoint, which query-api serves.

export const PATH_PREFIX = '/v1/realtime/';
/** query-api: POST, tenant API key -> ticket (step 1). */
export const PATH_TICKET = '/v1/realtime/ticket';
/** gateway: WebSocket upgrade, ?ticket= (step 1, 2). */
export const PATH_WS = '/v1/realtime/ws';
/** gateway: Server-Sent Events, ?ticket=&subs= (step 1, 2, 5). */
export const PATH_SSE = '/v1/realtime/sse';
/** gateway: instance and pipeline status, no tenant data, no auth (step 6). */
export const PATH_STATUS = '/v1/realtime/status';
