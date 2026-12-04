// Read routing in admin-api (Stage 6, step 2b, S6-F2). Every read of a service goes through the ReadRouter
// (packages/pg) with a route name and a class; writes go through TenantWriteService (primary, one transaction).
//
//   adminRead()   a tenant's own resources (config, limits, rules, endpoints, API keys): PRIMARY by default, because an
//                 admin reads what they just wrote (create-then-get, If-Match flows). ?consistency=eventual opts a
//                 request into the replica (class tolerant), e.g. a dashboard listing many tenants' rules.
//   'tolerant'    dashboards of metadata (usage, alerts, endpoint health): seconds of staleness are fine.
//   primaryOnEmpty on existence checks: a tenant created a moment ago is never a 404 because of replica lag.
//
// The full list of routes and their classes: docs/postgres-notes.md ("Read routing"), checked by
// tests/sharding/test/read-routes.spec.ts.

import { requestedConsistency } from '@eventpulse/pg';
import type { ReadClass } from '@eventpulse/pg';

export const READ_ROUTER = Symbol('READ_ROUTER');

export const adminRead = (): ReadClass => (requestedConsistency() === 'eventual' ? 'tolerant' : 'primary');
