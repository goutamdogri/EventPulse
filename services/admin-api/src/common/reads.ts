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

/**
 * S6-F5 (step 5c): every tenant-scoped read and write of admin-api goes through the TenantDb (packages/shard-router):
 * the tenant's shard from the directory (reads with step 2b routing on that shard), or the core database when no
 * directory is configured (SHARDING=off or no DIRECTORY_URL). READ_ROUTER (the core database) is left for nothing
 * tenant-scoped.
 */
export const TENANT_DB = Symbol('TENANT_DB');

export const adminRead = (): ReadClass => (requestedConsistency() === 'eventual' ? 'tolerant' : 'primary');
