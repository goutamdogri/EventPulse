# Tenant Self-Service Plan: keys, plans, limits and settings

*Source: the PRD's "Tenant admin" user ("defines rules, limits, and dashboards", PRD §3), which no stage builds for
the tenant themself: Stage 5 built the operator's admin API (`ADMIN_API_KEY`, every tenant), and Stage 9 deliberately
stopped at a read-only dashboard. This plan is a **product extension past the PRD**. It does not change any stage's
guarantees; it adds a tenant-facing way to use what Stages 3 to 5 already built. Requirement ids are `TS-F1` to
`TS-F9`.*

*Constraint carried over from Stage 9: **this machine cannot run the full stack or load**. Every step is built and
checked with light checks (unit and integration tests against Postgres in Testcontainers where they already run,
typecheck, lint, the dashboard in mock mode). Runs that need the whole stack go in Appendix B and are done later with
the Stage 9 deferred runs.*

---

## 0. What exists, what is missing

| Need | Already built | Missing |
| --- | --- | --- |
| Get an API key | admin-api `POST /v1/admin/tenants/:t/api-keys`: `epk_…` returned once, only the sha256 stored (`api_keys` on the tenant's shard, `api_key_index` in the directory). List, revoke. | A way for the **tenant** to do it. Keys have no permissions: every key can send and read. |
| Enforce limits | `tenant_limits` (rate, burst, payload, in-flight, action rate and concurrency, max rules), enforced by ingest-api (token bucket, 429 + `Retry-After` + `RateLimit-*`), changes applied through `config.changed` within seconds | **Plans**: limits are set tenant by tenant, by hand |
| See usage | daily counters (allowed, 429, 413; 35 days) in admin-api; the per-second `usage` channel in the gateway | The tenant cannot see their limits or how close they are |
| Manage rules, webhooks | admin-api CRUD, transaction + outbox, `If-Match`, field errors | Tenant access, and UI |
| Know who changed what | `config.changed` events | An audit trail a tenant can read |

The enforcement paths stay exactly as they are. This plan adds **who may change what**, **plans that set the
limits**, a **tenant-scoped API**, and the **dashboard pages** on top.

## 1. Decisions made up front

1. **Permissions are scopes on API keys, not user accounts.** A key carries `scopes`: `ingest` (send events), `read`
   (query API, realtime, dashboard views), `manage` (this plan's API). Existing keys become `{ingest, read}`, so
   nothing changes for them. User accounts with login, roles and SSO are the proper SaaS answer, but they are a project
   of their own (password storage, sessions, invitations, recovery); scopes give the same protection for a single
   tenant admin, reuse the auth path every service already has, and leave room for accounts later (an account would
   simply hold scopes). Written up as ADR 0039.
2. **The tenant API lives in admin-api, under `/v1/tenant/*`.** It calls the same services as the operator routes, so
   every write keeps one transaction, one outbox row, `If-Match` and the same validation. The tenant comes only from
   the key, never from the path. query-api stays read-only. The edge exposes `/v1/tenant/*`; `/v1/admin/*` stays
   internal.
3. **Plans are materialized into `tenant_limits`, never joined on the hot path.** A plan is a named set of limit
   values. Putting a tenant on a plan writes that plan's values (plus the tenant's overrides) into its `tenant_limits`
   row through the existing write path. ingest-api, the rule engine and the notifier keep reading `tenant_limits`
   exactly as today. Editing a plan re-materializes every tenant on it with a resumable job.
4. **No billing.** Changing plan is an operator action (`PUT /v1/admin/tenants/:t/plan`). The tenant sees their plan
   and its limits, and the dashboard says how to ask for a change. Payment, invoices and self-upgrade are out of scope.
5. **Secrets are shown once, never kept.** A new key or webhook secret is in one response; the dashboard shows it in
   a one-time panel with a copy button, holds it only in that component's state, and drops it when the panel closes.
   Never in Redux, a URL, sessionStorage or logs.
6. **Every tenant write is audited**: who (the key's label and hash prefix), what, when, before and after versions,
   in a `tenant_audit` table on the tenant's shard, readable by the tenant.

| Step | Owns | One-line summary |
| --- | --- | --- |
| 0 | (foundations) | ADR 0039, migrations (scopes, plans, audit), `packages/tenant-auth` returns scopes, edge route |
| 1 | TS-F1 | Key scopes enforced everywhere: ingest needs `ingest`, query and realtime need `read`, `/v1/tenant/*` needs `manage` |
| 2 | TS-F2, TS-F3 | Plans: catalog, assignment, materialization into `tenant_limits`, re-materialization job |
| 3 | TS-F4 | Tenant API, part 1: who am I, plan and limits, usage, API keys (create once, list, revoke) |
| 4 | TS-F5 | Tenant API, part 2: rules and webhook endpoints (CRUD, rotate secret, health), audit log |
| 5 | TS-F6 | Dashboard: Settings area, API keys page, scope-aware sign-in |
| 6 | TS-F7 | Dashboard: Usage and limits page (live rate against the limit, 429s, daily usage, plan) |
| 7 | TS-F8 | Dashboard: Rules and Webhooks pages, Activity (audit) page |
| 8 | TS-F9 (optional) | Monthly event quota per plan: counted, warned at 80%, enforced at 100% |
| 9 | (close-out) | Guarantees, docs, deferred runs, demo-seed updates |

---

## Step 0: Foundations

### 0.1 Build

- **ADR 0039** "Tenant permissions: key scopes now, accounts later": options (scopes, accounts with sessions, an
  external identity provider), the choice and its limits (anyone holding a `manage` key is the tenant admin; no
  per-person audit beyond the key's label).
- **Migrations**
  - shard `api_keys`: `scopes text[] NOT NULL DEFAULT '{ingest,read}' CHECK (scopes <@ '{ingest,read,manage}' AND
    cardinality(scopes) > 0)`, `expires_at timestamptz` (optional expiry), `last_used_day date` (see step 3).
  - directory `api_key_index`: unchanged (hash to tenant). Scopes live on the shard row with the revocation, so a scope
    and a revoke are read together.
  - directory `plans (plan_id text PK, name text, limits jsonb NOT NULL, monthly_events bigint NULL, version bigint,
    updated_at)`, global. `limits` is validated by `validateLimits` from `packages/tenant-config`.
  - shard `tenant_limits`: `plan_id text NULL`, `plan_version bigint NULL`, `overrides jsonb NOT NULL DEFAULT '{}'`.
    A NULL `plan_id` is a tenant with hand-set limits, as today.
  - shard `tenant_audit (tenant_id, at, key_hash_prefix, key_label, action, entity, entity_id, version_before,
    version_after, detail jsonb)`, partitioned monthly like `alert_transitions`, kept 13 months.
- **`packages/tenant-auth`** returns `{tenantId, keyHash, scopes, label}` instead of the tenant alone; the 30 s cache
  (`AUTH_CACHE_TTL_MS`) caches scopes with the key, so a scope change or revoke takes effect within 30 s, as revokes
  do today.
- **Edge** (Envoy, `deploy/helm/envoy`): route `/v1/tenant/*` to admin-api. `/v1/admin/*` stays unrouted; the chart
  test that already asserts it (`envoy_test.yaml`) gains a positive case for `/v1/tenant`.
- **Seed plans** in `make demo-seed`: `free` (10 events/s, burst 20, 5 rules), `team` (200/s, burst 400, 50 rules),
  `scale` (2,000/s, burst 4,000, 500 rules). Numbers are placeholders chosen to make the demo's 429s visible.

### 0.2 Done when

- [ ] Light: migrations apply and roll back on a fresh database (directory and shard); existing keys read back with
  `{ingest, read}`; `tenant-auth` unit tests for scopes, expiry and the cache.
- [ ] Light: ADR 0039 written.
- [ ] Deferred: B.1.

---

## Step 1: Scopes enforced (TS-F1)

### 1.1 Build

- ingest-api: a key without `ingest` gets **403** `{error: "insufficient_scope", required: "ingest"}`; nothing is
  written. Checked right after authentication, before the rate limit (so a read-only key does not spend tokens).
- query-api and the realtime gateway (ticket endpoint): `read` required, same 403.
- admin-api `/v1/tenant/*`: `manage` required.
- An expired key is treated as unknown: 401, like a revoked one.
- `docs/api-contract.md`: 403 `insufficient_scope` added to each API's status table; key scopes documented.

### 1.2 Tests

- Unit: the scope check per service (allowed, missing, expired).
- Integration (where Testcontainers already runs): a `{read}` key gets 403 on `POST /v1/events` and nothing reaches
  Kafka; an `{ingest}` key gets 403 on `/v1/aggregates`; tenant A's `manage` key never reaches tenant B (the path has
  no tenant to change).

### 1.3 Done when

- [ ] Light: the tests above; existing ingest and query suites still pass with default scopes.
- [ ] Deferred: B.2.

---

## Step 2: Plans (TS-F2, TS-F3)

### 2.1 Build

- **Effective limits** = the plan's `limits`, then the tenant's `overrides` on top (an override is a single field,
  for example a bigger burst for one tenant). `effectiveLimits()` in `packages/tenant-config` gains this merge and is
  the only place it happens.
- Operator routes in admin-api:
  - `GET/PUT /v1/admin/plans[/:plan]` (catalog; `PUT` validates and bumps `version`).
  - `PUT /v1/admin/tenants/:t/plan {plan_id, overrides?}`: writes the merged values into `tenant_limits` with
    `plan_id`, `plan_version` and `overrides`, in one transaction with its `config.changed` row (the Stage 5 path).
    ingest picks it up the way it picks up a limits change today.
  - `PUT /v1/admin/tenants/:t/limits` keeps working and sets `plan_id` to NULL (hand-set limits), so nothing about
    the current operator workflow breaks.
- **Re-materialization** when a plan changes: a job in admin-api (or `tools/plan-rollout`) walks the tenants on that
  plan whose `plan_version` is older, shard by shard, in pages, and writes each one through the same path. It is
  resumable (the `plan_version` column is the checkpoint) and rate-limited so it never floods `config.changed`.
  `GET /v1/admin/plans/:plan/rollout` reports how many tenants are behind.

### 2.2 Tests

- Unit: the merge (plan only, plan + overrides, an override that breaks a rule such as burst below rate is a 400 with
  field errors).
- Integration: assign a plan, read `tenant_limits` back, exactly one outbox row; edit the plan, run the job twice
  (second run writes nothing); a crash between tenants resumes where it stopped.

### 2.3 Done when

- [ ] Light: tests above.
- [ ] Deferred: B.3 (a plan change reaches ingest within the config-change SLO and a tenant's 429 point moves).

---

## Step 3: Tenant API, part 1: account, usage and keys (TS-F4)

### 3.1 Build

All routes need a `manage` key unless noted, take the tenant from the key, and return the admin API's error shapes.

| Route | What |
| --- | --- |
| `GET /v1/tenant` (any scope) | `{tenant_id, name, plan: {plan_id, name} \| null, caller: {scopes, label}}`. The dashboard uses it to know what to show |
| `GET /v1/tenant/limits` (`read` or `manage`) | the effective limits, the plan's values and the overrides, so the UI can say "your plan gives 200/s" |
| `GET /v1/tenant/usage?from&to` (`read` or `manage`) | the admin usage read, for this tenant only |
| `GET /v1/tenant/api-keys` | label, scopes, hash prefix (first 8 hex), created, expires, revoked, `last_used_day` |
| `POST /v1/tenant/api-keys {label, scopes, expires_in_days?}` | 201 with `api_key`, **returned once**. Scopes must be a subset of the caller's |
| `DELETE /v1/tenant/api-keys/:hashPrefix` | revoke (shard first, then index, as today). **409** when it is the tenant's last unrevoked `manage` key, so a tenant cannot lock themself out |

- `last_used_day`: ingest and query bump a Redis set `keys-used:{yyyymmdd}`; a once-a-day sweep writes the day into
  `api_keys`. No write on the hot path; "last used" is day-precise, which is what the UI needs to spot unused keys.
- The management routes have their own small rate limit per tenant (for example 10 writes per second), separate from
  the ingest bucket.
- Every write adds a `tenant_audit` row in the same transaction (step 4 exposes it).

### 3.2 Tests

- Integration: create a key and authenticate with it at ingest; the key is in exactly one response; list never shows
  it; revoke and see 401 within the auth cache TTL; the last `manage` key cannot be revoked; a `{read, manage}` key
  cannot create an `{ingest}` key; tenant isolation (B's keys never listed for A).

### 3.3 Done when

- [ ] Light: tests above; `docs/api-contract.md` "Tenant API" section.
- [ ] Deferred: B.4.

---

## Step 4: Tenant API, part 2: rules, webhooks, audit (TS-F5)

### 4.1 Build

- `/v1/tenant/rules` and `/v1/tenant/endpoints`: the admin routes' behaviour, tenant from the key: CRUD, `PATCH
  {enabled}`, `If-Match`, `max_rules` (409), endpoint `rotate-secret` (secret returned once), `health`, URL checks
  (`blocked_destination`).
- `GET /v1/tenant/audit?from&to&cursor`: the tenant's audit rows, newest first, keyset paged like the alert history.
- `POST /v1/tenant/rules/preview {rule}`: evaluates a draft rule against the last 24 h of aggregates (query-api read)
  and returns how many times it would have fired. The rule form uses it so a tenant sees the effect of a threshold
  before saving.

### 4.2 Tests

- Integration: a rule created through `/v1/tenant` fires like one created by the operator (same row, same outbox
  event); stale `If-Match` is 412; every write has one audit row with the right versions; preview on known data gives
  the known count.

### 4.3 Done when

- [ ] Light: tests above.
- [ ] Deferred: B.5.

---

## Step 5: Dashboard Settings and API keys (TS-F6)

### 5.1 Build

- **Sign-in**: after a key is entered, `GET /v1/tenant` tells the shell its scopes. The views need `read`; a key
  without it gets a clear refusal on the key screen. The Settings item shows for every key; pages that change things
  show their controls only with `manage`, and otherwise say "Sign in with a management key to change these."
- **Settings** in the sidebar (cog icon) with sub-pages: API keys, Usage and limits, Rules, Webhooks, Activity. One
  route each (`#/settings/keys`, …), kept in the hash like the other views.
- **API keys page**:
  - a table: label, scopes as chips, `epk_1a2b3c4d…`, created, last used ("today", "12 days ago", "never"), expiry,
    a Revoke button with a confirm dialog that names the key;
  - "Create key": label, scope checkboxes with one line each on what they allow, optional expiry;
  - the new key in a **one-time panel**: monospace value, Copy button, "This is the only time the key is shown", and a
    snippet (`curl -H "Authorization: Bearer …" …/v1/events`). Closing the panel forgets the key.
- RTK Query endpoints with tags (`Keys`), invalidated by create and revoke.

### 5.2 Tests

- Component (MSW): create shows the key once and closing forgets it (not in the store, not in the DOM); revoke asks
  first; a key without `manage` sees no create or revoke controls; the last-manage 409 shows its message.

### 5.3 Done when

- [ ] Light: tests, typecheck, lint, mock-mode look at desktop and phone width.
- [ ] Deferred: B.6.

---

## Step 6: Usage and limits page (TS-F7)

### 6.1 Build

- **Plan card**: plan name, its main limits in words ("200 events a second, bursts of 400, 50 alert rules"), any
  override marked, and "To change plan, contact your operator."
- **Right now**: the live accepted rate from the `usage` channel against `rate_per_s`, as a gauge that turns amber
  at 80% and red when 429s appear; the last 2 minutes as bars (accepted and rate-limited), reusing the Demo panel's
  chart.
- **Last 35 days**: daily accepted, rate-limited (429) and payload-rejected (413) as stacked bars from `/v1/tenant/usage`, with the totals.
- **What the limits mean**: one line per limit with what happens at it (429 with `Retry-After`, 413, 409 on rule
  create), so a developer reading 429s in their logs knows why.
- **Rules**: rules used against `max_rules`.

### 6.2 Tests

- Component: gauge states (below, near, over); the page with and without a plan; usage error with a retry.

### 6.3 Done when

- [ ] Light: tests, mock-mode look.
- [ ] Deferred: B.7 (drive a tenant past its limit and watch the gauge and the 429 bars).

---

## Step 7: Rules, Webhooks and Activity pages (TS-F8)

### 7.1 Build

- **Rules**: the list with each rule in words (the sentence the Alerts cards already use), enabled toggle, edit,
  delete. The form: event type (picker from `/v1/types`), metric, window, operator, threshold, clear value, "for N
  windows", severity, webhook endpoint; a live sentence of the rule as it is typed, and the **preview** ("would have
  fired 3 times in the last 24 h") before saving. 412 on a stale edit offers to reload.
- **Webhooks**: endpoints with their health (breaker state, last hour of deliveries); create (secret shown once, like
  keys), rotate secret (shows the overlap end), disable, delete (409 lists the rules that use it).
- **Activity**: the audit log as a timeline: "Key *ci-pipeline* created by *admin-laptop*, 14:02".

### 7.2 Tests

- Component: the rule sentence follows the form; preview shown before save; 409 at `max_rules` and on endpoint delete
  explained; secrets shown once.

### 7.3 Done when

- [ ] Light: tests, mock-mode look.
- [ ] Deferred: B.8 (create a rule in the UI, push events over it, see it fire on the Alerts page).

---

## Step 8 (optional): Monthly quota (TS-F9)

- `plans.monthly_events`: events a tenant may send per calendar month (UTC).
- Counting: ingest already counts allowed events per day in Redis; a month total is the sum of the days. ingest reads
  it from a small per-tenant cache (refreshed every 10 s), so the check costs nothing per request.
- At 80% the tenant gets a banner in the dashboard (and an optional webhook `quota.warning`); at 100% ingest returns
  **429 `{reason: "quota_exceeded"}`** with `Retry-After` set to the next month, distinct from the per-second limit.
  Being a few seconds late to stop (the cache) is accepted and documented: a quota is a billing boundary, not a safety
  limit.
- Usage page: month-to-date against the quota, with the projection to month end.
- Deferred: B.9.

---

## Step 9: Close-out

- Guarantees drafted (numbered after Stage 9's):
  - a key or webhook secret appears in exactly one response and is never stored in plain text;
  - a key without the required scope changes nothing (403 before any write);
  - a tenant's `manage` key can read or change only that tenant;
  - a plan change reaches every tenant on the plan, once, and enforcement follows within the config-change SLO;
  - every tenant write has exactly one audit row.
- Docs: `docs/api-contract.md` (Tenant API, scopes, 403), `docs/dashboard.md` (Settings), admin-api README (plans,
  tenant routes), a runbook "tenant locked out" (operator creates a new `manage` key).
- `make demo-seed`: each demo tenant on a plan, one `manage` key and one `ingest` key in `.run/demo/keys.env`.

---

## Appendix A: Security notes

- Bearer keys in a header, no cookies, so no CSRF surface; the edge keeps `/v1/admin/*` internal.
- Scope escalation is impossible by construction: a created key's scopes are a subset of the caller's.
- Self-lockout is prevented (last `manage` key), and recovery is an operator runbook, not a backdoor.
- Management writes are rate-limited separately from ingest, and audited.
- The dashboard never stores secrets beyond the one-time panel; a test asserts the key is gone from the DOM after it
  closes.

## Appendix B: Deferred runs

| ID | Run | Expected |
| --- | --- | --- |
| B.1 | `make up`, migrations on directory and every shard | applied, existing keys `{ingest, read}` |
| B.2 | each service with keys of each scope | 403 where the scope is missing, nothing written |
| B.3 | move a tenant from `free` to `team` under load | 429s stop within the config-change SLO |
| B.4 | create, use, revoke a key through `/v1/tenant` | works at ingest; 401 within 30 s of revoke |
| B.5 | rule and endpoint CRUD through `/v1/tenant`, audit rows | same behaviour as the admin routes |
| B.6 | dashboard: create a key, send events with it from a terminal | accepted; key shown once |
| B.7 | push a tenant past `rate_per_s` | gauge red, 429 bars, the `RateLimit-*` headers match the page |
| B.8 | create a rule in the UI and cross its threshold | fires on the Alerts page and at the webhook |
| B.9 | (optional) quota at 80% and 100% | banner, then 429 `quota_exceeded` |
