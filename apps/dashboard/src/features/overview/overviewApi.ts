import { PATH_STATUS, type PipelineState } from '@eventpulse/realtime-protocol';
import { api } from '../../services/api';

// GET /v1/realtime/status (protocol §9.3): the gateway's pipeline view and the prober's end-to-end freshness.
// No tenant data. The Overview polls it every 10 s while the tab has focus.

export interface RealtimeStatus {
  instance: string;
  ready: boolean;
  draining: boolean;
  pipeline: PipelineState;
  watermark_ms: number | null;
  last_probe_at: number | null;
  connections: number;
  freshness: { p50_s: number | null; p99_s: number | null } | null;
}

export const overviewApi = api.injectEndpoints({
  endpoints: (builder) => ({
    getRealtimeStatus: builder.query<RealtimeStatus, void>({
      query: () => PATH_STATUS.replace(/^\//, ''),
    }),
  }),
});

export const { useGetRealtimeStatusQuery } = overviewApi;

export const STATUS_POLL_MS = 10_000;
