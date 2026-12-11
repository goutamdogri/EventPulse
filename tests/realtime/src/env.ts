// Where the tests find the services. Defaults are the make up ports (docs/plans/stage-9-server-build-plan.md, step 0).

export const GW_URL = process.env.GW_URL ?? 'http://localhost:8120';
export const GW2_URL = process.env.GW2_URL ?? 'http://localhost:8121';
export const EDGE_URL = process.env.EDGE_URL ?? 'http://localhost:8080';
export const QUERY_API_URL = process.env.QUERY_API_URL ?? 'http://localhost:8050';
export const SCHEMA_REGISTRY_URL = process.env.SCHEMA_REGISTRY_URL ?? 'http://localhost:8081';

/** http(s)://host -> ws(s)://host */
export const toWs = (httpUrl: string) => httpUrl.replace(/^http/, 'ws');
