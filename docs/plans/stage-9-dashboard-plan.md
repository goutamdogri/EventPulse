# Stage 9 Dashboard Plan: Frontend and Real-Time (browser side)

*Source: `PRDs/EventPulse Stage 9 Frontend and Real-Time.md`. Companion to the
[server build plan](stage-9-server-build-plan.md), which delivered every server API and the browser's contract in
[`docs/realtime-protocol.md`](../realtime-protocol.md). Scope: the React dashboard `apps/dashboard`. It covers the
browser half of S9-F7 (the three views), S9-F8 (data age, connection status, stale marking) and S9-F9 (frame rate,
long tasks, heap over 1 h). It also covers the client duties the server plan's "Frontend hand-off" lists hand over
for S9-F1, F3, F4, F5, F6 and F10. The break-it experiments U1 to U12 are out of scope. Appendix B only makes sure
the dashboard exposes the knobs and the browser metrics they need.*

*Constraint carried over from the server plan: **this machine cannot run the full stack or load**. Every step is
built and checked with light checks only: unit and component tests in jsdom, typecheck, lint, `vite build`, and the
**mock transport** (step 1), which lets the whole UI run in a browser with no gateway at all. Every run that needs the
stack, a real browser under load or an hour of wall time is listed in Appendix C and done later, in the cloud or on a
bigger machine, together with the server plan's deferred runs ([stage-9-deferred-runs.md](stage-9-deferred-runs.md)).*

*The PRD: "This stage matters least for the skill goal, so the aim is a convincing demo, not a product." So there is
no design system, no routing library, no auth UI beyond pasting a key, and no polish past what the budget and the
video need. The **state and data layer, though, is built the industry-standard way**: Redux Toolkit for client state,
RTK Query for every HTTP call, the WebSocket owned by a Redux middleware, typed hooks, memoized selectors, feature
folders, `setupStore` + `renderWithProviders` + MSW in tests (the patterns of the official Redux style guide and the
RTK docs). The high-rate path is made to fit Redux rather than bypass it (section "Redux and a high-rate stream").*

---

## 0. How to use this plan

- There are **nine steps**: Step 0 for foundations, steps 1 to 7 to build, step 8 to close out. Each browser-half
  requirement is owned by **exactly one** step.
- Every step ends with **"Done when"**, split into **light** checks (done here, before the step is committed) and
  **deferred** runs (written into Appendix C, done later). A step is complete when its light boxes are ticked and its
  deferred runs are written down.
- Every step gets an **"Implementation notes"** section, filled in while building.
- Commit only when you say so (project rule), at the end of a step, same style (`S9 dashboard step 2: Redux stream middleware, batched flushes, capped series (S9-F9)`).
- `make test-all` and `make guarantees` run once, in the close-out, and only where the machine allows it (deferred).
- High-rate data never goes into React component state, and never dispatches per message (PRD §11). Both rules are
  tested, not just intended (step 2).

| Step | Owns | One-line summary |
| --- | --- | --- |
| 0 | (foundations) | `apps/dashboard` scaffold (Vite + React 19 + TypeScript), Redux Toolkit store (`configureStore`, typed hooks), the RTK Query `api` slice with its base query, MSW, test utilities, Vite proxy that mirrors the edge, Make targets, lint and typecheck wiring, the edge `/` route |
| 1 | S9-F1, F3, F4, F5, F6 (client duties) | `src/realtime/`: the connection core with no React and no Redux. Ticket via an injected function (the RTK Query mutation), WebSocket and SSE transports, `closeAction`, backoff with jitter, resume, `SeqTracker` gap detection and resync, `goaway`, offline detection, clock offset. Also the **mock transport** |
| 2 | S9-F9 (render half) | Redux side of the stream: the `realtime` middleware that owns the connection, a frame buffer flushed as **one batched action per animation frame, at most 10 per second**, the slices (`connection`, `status`, `series`, `alerts`, `usage`) with capped series, memoized selectors, pause when the tab is hidden |
| 3 | S9-F8 | Data-age indicator and connection status everywhere: `uiState` per series, the state table of protocol §9.2 as components, "no flat line" chart rule, the reconnect banner |
| 4 | S9-F7 Overview | Overview view: live throughput by event type (top 8 + `__other__` + `__total__`), top-types table, freshness panel. Canvas charts. ADR 0038 (chart library) decided with a measurement |
| 5 | S9-F7 Alerts, Explore | Alerts view (the `alerts` channel plus `/v1/alerts/history`) and the Explore view (time range picker over `/v1/aggregates`, `/top-types`, `/types`, `max_points`) |
| 6 | S9-F10 (browser half) | Demo panel: the `usage` channel (accepted, 429, payload-rejected per tenant), tenant switcher, scenario phase markers, the views the video shows |
| 7 | S9-F9 (measure) | Performance instrumentation (frame rate, long tasks, JS heap, React commits, update-to-paint latency) in an overlay and on `window.__ep_perf`; a Playwright perf and soak harness with CPU throttling; `perf-budget.md` browser half (method written here, numbers deferred) |
| 8 | (close-out) | Playwright e2e specs (live data, gateway kill, stale, consistency with the Query API), guarantees draft G40+, docs, the tag checklist for `stage-9-complete` |

### Target layout

```
apps/dashboard/
  index.html  vite.config.ts  tsconfig.json  vitest.config.ts  playwright.config.ts   (0, 7, 8)
  src/main.tsx                                    # <Provider store>, MSW in mock mode                 (0)
  src/app/                                                                                             (0, 2)
    store.ts        setupStore(preloadedState?) via configureStore; RootState, AppStore, AppDispatch
    hooks.ts        useAppDispatch / useAppSelector (.withTypes), the only hooks components import
    App.tsx         shell: key gate, nav (3 views + demo), banner
  src/services/                                   # RTK Query                                          (0, 4, 5, 6)
    api.ts          createApi: baseQuery (fetchBaseQuery + prepareHeaders from credentials), tagTypes,
                    empty endpoints; features inject theirs with api.injectEndpoints
    credentials.ts  the API key, in memory + sessionStorage only, never in Redux state
  src/realtime/                                   # no React, no Redux                                 (1)
    backoff.ts      exponential backoff with full jitter, floors from close codes / Retry-After / goaway
    connection.ts   one connection: state machine, subscriptions, resume, resync, offline timer, clock
    transport.ts    interface; ws.ts, sse.ts, mock.ts implement it
    mock.ts         in-browser fake gateway: speaks the protocol package frames, scripted faults
  src/features/                                   # feature folders (Redux style guide)               (2-6)
    realtime/       realtimeMiddleware.ts (owns the connection), frameBuffer.ts, realtimeActions.ts,
                    connectionSlice.ts, statusSlice.ts (pipeline, clock offset, uiState selectors)
    series/         seriesSlice.ts (createEntityAdapter, capped points), selectors.ts (createSelector)
    overview/       Overview.tsx, ThroughputChart.tsx, TopTypesTable.tsx, FreshnessPanel.tsx, overviewApi.ts
    alerts/         alertsSlice.ts (live channel, entity adapter), alertsApi.ts (history: infinite query), Alerts.tsx
    explore/        exploreSlice.ts (range, types, metric), exploreApi.ts (aggregates, top-types, types), Explore.tsx
    demo/           usageSlice.ts, usageApi.ts (/v1/usage), Demo.tsx, markers
    perf/           perfSlice.ts, frame rate / long tasks / heap / commits / dispatch cost             (7)
  src/components/                                 # shared presentational components                  (3, 4)
    status/  (ConnectionBadge, DataAge, StaleOverlay, ReconnectBanner)
    charts/  (LineChart on canvas via the ADR 0038 library, Sparkline)
  src/test/                                       # renderWithProviders, setupStore fixtures, MSW handlers + server
  src/**/*.spec.ts(x)                             # Vitest + React Testing Library + MSW in jsdom
  e2e/*.spec.ts                                   # Playwright (runs deferred)                        (7, 8)
docs/adr/0038-chart-library.md                    (4)
docs/perf-budget.md  (browser half)               (7)
docs/dashboard.md    (how to run, key entry, mock mode, what each state means)   (0, 8)
```

### Cross-cutting decisions made up front

| Decision | Choice | Why | Owner |
| --- | --- | --- | --- |
| Build tool, framework | Vite 8 (already in the repo for Vitest) + React 19 + TypeScript, strict, ESM | PRD §2; the repo already pins Vite 8 | 0 |
| Client state | **Redux Toolkit** (`configureStore`, `createSlice`, `createEntityAdapter`, `createSelector`, `createListenerMiddleware`), `react-redux` typed hooks, Redux DevTools in development | the industry standard for a React app with shared, event-driven state; predictable updates, time-travel debugging, a testing story the whole ecosystem uses | 0, 2 |
| Server state (HTTP) | **RTK Query**, one `api` slice, endpoints injected per feature, tags for invalidation, `pollingInterval` for status, an **infinite query** for alert history | no hand-written fetch/loading/error/cache code; request dedup, abort on argument change and cache lifetimes come for free | 0, 4, 5, 6 |
| WebSocket / SSE | Owned by a **custom Redux middleware** (`realtimeMiddleware`), started and stopped by actions; the connection core it wraps (step 1) knows nothing of Redux | the Redux style guide's pattern for persistent connections: side effects in middleware, never in reducers or components; one multiplexed socket serves every view (RTK Query's per-endpoint `onCacheEntryAdded` streaming fits one socket per query, not one socket with many subscriptions) | 1, 2 |
| Cross-slice reactions | `createListenerMiddleware`: e.g. an alert resolving on the live channel invalidates the `AlertHistory` tag; a `4010 revoked` close clears credentials | reactions stay declarative and testable instead of living in components | 2, 5 |
| Charts | Canvas. **uPlot** is the candidate, compared against one SVG library (Recharts) in a measured spike, decided in ADR 0038 | PRD §2 asks for the comparison; U8 needs both available | 4 |
| Router | None: four views behind a tab state stored in the URL hash (`#/overview`) | four screens, no nesting; a router adds nothing to the demo | 0 |
| Styling | **Tailwind CSS v4** (`@tailwindcss/vite`, CSS-first: tokens as `@theme` variables in `src/styles.css`, utility classes in components, shared primitives in `src/components/`). The visual identity is the **"strip chart" design system** in [docs/dashboard.md](../dashboard.md#design-system-strip-chart): graph paper, a blue pen trace, red ink for alarms; Bricolage Grotesque + IBM Plex Sans, self-hosted. Every view is planned against it before it is built (palette, type, layout), then screenshotted and critiqued in the mock mode | the dashboard is the video's demo vehicle: it must look like a product with its own identity, not a template (no SaaS card kit, no dark-plus-one-neon, no all-caps labels); one bold element (the trace), everything else quiet | 0 |
| Origin | Always same-origin: the edge `:8080` in deployments, the **Vite proxy** in development, mirroring the edge routes (`/v1/realtime/*` with `ws: true` -> gateways, `/v1/*` -> query-api) | the SSE resume cookie and the ticket need same origin (server plan 5.7, 8.7); no CORS in the browser path | 0 |
| Credentials | The tenant API key is pasted once into a key gate, kept **in memory and `sessionStorage` only** (never `localStorage`, never in a URL, **never in Redux state**: Redux holds only `hasKey` and a label), read by RTK Query's `prepareHeaders` and sent only as `Authorization: Bearer` to the same origin. The ticket comes from an RTK Query **mutation** (never cached) and goes in the WS/SSE URL (protocol §3.1). DevTools gets an `actionSanitizer`/`stateSanitizer` that blanks the ticket | keys and tickets never leak to history, logs, DevTools or a state export; the tenant comes from the key, never from the UI | 0, 1 |
| Transport | WebSocket by default; SSE selectable (`?transport=sse`) for U10 and the "read-only embed" case; **mock** selectable (`?transport=mock`) | ADR 0037 made WebSocket the dashboard's transport | 1 |
| Shared code | Import `@eventpulse/realtime-protocol` (browser-safe) for frame types, `closeAction`, `SeqTracker`, `ClockOffset`, `uiState`, limits and paths: **never re-implement them** | one protocol definition; the gateway's tests already cover it | 1 |
| Dispatch rate | Network frames never dispatch one by one. They land in the middleware's buffer (latest per key) and are flushed as **one `realtime/framesFlushed` action per animation frame, at most 10 per second** (PRD "client store sketch"). Status ticks are their own low-rate action | the gateway sends at most 4 frames/s per subscription, but many subscriptions; one dispatch per tick keeps reducer, selector and React work independent of the input rate | 2 |
| Bounded memory | Every series keeps at most `SERIES_CAP` points (default 600 = 10 min at 1 s) as plain serializable arrays trimmed in the reducer; alert history keeps at most 200 rows (infinite query `maxPages`); nothing grows with time | PRD §11 "unbounded buffers ... in the client"; plain arrays keep Redux state serializable (no typed arrays in the store) | 2 |
| Redux dev checks | `serializableCheck` and `immutableCheck` on in development and tests, with `warnAfter` raised and the `series` path ignored only if step 7 measures them as the dev-mode bottleneck (production builds never run them) | keep RTK's safety nets; never let dev-only checks skew a perf measurement (perf runs use the production build) | 0, 7 |
| Hidden tab | `visibilitychange`: stop the rAF loop and drop chart work; keep the socket (status keeps flowing, conflation keeps the buffer small); on show, one commit of the latest state | U7; a hidden tab's rAF is throttled anyway, so draining on show is the honest choice | 2 |
| Tests | Vitest 4 + jsdom + React Testing Library; reducers and selectors tested as pure functions; components through `renderWithProviders(ui, { preloadedState })` on a fresh `setupStore()`; HTTP mocked at the network layer with **MSW** (not by mocking RTK Query or `fetch`); Playwright for e2e and perf (deferred runs; specs written here) | the Redux docs' recommended testing approach: test behaviour through the real store, not implementation details; PRD §7 | 0 |

### Redux and a high-rate stream

The PRD's pitfall is "storing high-rate data in React state and re-rendering on each message". Redux does not avoid
that on its own: a dispatch per WebSocket message would run every reducer, every `useAppSelector` and possibly a
render per message. The design keeps Redux the single source of truth and makes its cost independent of the input
rate:

```
gateway --frames--> connection core (step 1) --onFrame--> realtimeMiddleware
                                                             | frameBuffer: Map<cellKey, latest cell>   (no dispatch)
                                                             | requestAnimationFrame, >= 100 ms since last flush
                                                             v
                                         dispatch(framesFlushed({ cells, removes, snapshots, alerts, usage }))
                                                             |
                     seriesSlice / alertsSlice / usageSlice reducers (Immer, capped arrays)
                                                             |
                   memoized selectors (createSelector) -> components re-render only when their slice changed
```

- At most 10 data dispatches per second, plus a 2 Hz `clock/ticked` so data age keeps growing when no data comes.
- Snapshots and resyncs replace a series in one action; `remove` deletes its entity.
- Connection lifecycle (`connecting`, `open`, `offline`, `closed{code}`) is dispatched as it happens (rare events).
- Charts read the capped arrays through a memoized selector that returns uPlot's column format; the selector's output
  changes identity only when the series changed, so uPlot redraws at most once per flush.
- Measured in step 7 (reducer time and dispatch-to-paint). If Immer's cost on the series arrays shows up in the
  budget, the fallback stays within RTK: `series` stores a fixed-size ring as plain arrays plus a head index, so a
  push is O(1) instead of a shift. That change is recorded in step 7's notes, not taken up front.

### Ports and names

- Dashboard dev server `:5173` (reserved in the server plan); `vite preview` `:4173`.
- Next free numbers: ADR `0038`, guarantee `G40` (G34-G39 are the server's draft).
- Make targets: `dashboard-dev`, `dashboard-mock`, `dashboard-build`, `dashboard-test`, `dashboard-e2e`, `dashboard-perf`.

---

## Step 0: Foundations

### 0.1 Build

1. `apps/dashboard/package.json` (`@eventpulse/dashboard`, private, `type: module`), with these dependencies:
   - runtime: `react`, `react-dom`, `@reduxjs/toolkit` (2.x, which includes RTK Query and infinite queries),
     `react-redux` (9.x), `uplot`; Recharts is added only in step 4's measurement branch;
   - dev: `@vitejs/plugin-react`, `tailwindcss` + `@tailwindcss/vite` (v4), `@types/react`, `@types/react-dom`, `jsdom`, `@testing-library/react`,
     `@testing-library/user-event`, `@testing-library/jest-dom`, `msw` (2.x), `@playwright/test`.

   **Installing these needs a download (your permission).** They are not in the local pnpm store. A Chromium build
   (`chromium-1223`) is already in `~/.cache/ms-playwright`, so pin `@playwright/test` to the version that uses it, to
   avoid a browser download.
2. Point `vite.config.ts` straight at the TypeScript source of `@eventpulse/realtime-protocol` (no build step in dev).
   Set up the proxy table described in the "Origin" decision. `VITE_EDGE` sets the edge address: `http://localhost:8080`
   by default, or a gateway `:8120` plus query-api `:8050` when there is no edge.
3. `tsconfig.json`: extend the repo base, add the DOM libs and `jsx: react-jsx`, and keep `erasableSyntaxOnly` like the
   rest of the repo.
4. The shell: `App.tsx` with a key gate, hash tabs (Overview, Alerts, Explore, Demo) and an empty banner slot, styled with Tailwind (tokens in `src/styles.css`).
5. The Redux foundation, following the RTK TypeScript quick start:
   - `src/app/store.ts`: `setupStore(preloadedState?)` built with `combineSlices` (slices and `api` added lazily by
     features with `.inject`), `configureStore` with `api.middleware`, the listener middleware and (step 2) the
     realtime middleware; `RootState`, `AppStore`, `AppDispatch` types exported. DevTools on in development only,
     with the sanitizers from the "Credentials" decision.
   - `src/app/hooks.ts`: `useAppDispatch = useDispatch.withTypes<AppDispatch>()`, `useAppSelector =
     useSelector.withTypes<RootState>()`. An ESLint `no-restricted-imports` rule forbids plain
     `useSelector`/`useDispatch` in components.
   - `src/services/api.ts`: `createApi({ reducerPath: 'api', baseQuery, tagTypes: ['Types', 'Alerts',
     'AlertHistory', 'Usage'], endpoints: () => ({}) })`. `baseQuery` is `fetchBaseQuery({ baseUrl: '/' })` with
     `prepareHeaders` reading `credentials.ts`, wrapped once to map errors to one `ApiError` shape (status,
     `error` code from `docs/api-contract.md`, `Retry-After`) and to turn a `401` into `auth/keyRejected`.
   - `src/test/`: `renderWithProviders(ui, { preloadedState, store })`, MSW `handlers.ts` built from the example
     responses in `docs/api-contract.md`, and `server.ts` started in `vitest.setup.ts` with
     `onUnhandledRequest: 'error'`.
   - Mock mode (`?transport=mock`) also starts MSW's browser worker with the same handlers, so the HTTP views work
     with no backend too.
6. Repo wiring:
   - `make typecheck`, `make lint`, `make lint-console` cover `apps/dashboard`. The rule against `console` in
     production code applies; a `debug.ts` logger that stays silent unless `?debug=1` is allowed.
   - New Make targets as listed above; `test-all` gains `dashboard-test`.
7. Edge `/` route. Add a `/` route to the edge that serves the built dashboard (`apps/dashboard/dist`), either through
   a small static cluster or Envoy's direct response for `index.html`, with the assets under `/assets/`. **This is a
   decision for step 0.** Stage 7's tests expect a 404 on `/`, so they change in the same step (server plan 8.7).
8. `docs/dashboard.md`: how to run in each mode (mock, against the local edge, against the cloud edge), and how to get
   a key (`make demo-seed`, then `.run/demo/keys.env`; never paste it into chat or a commit).

### 0.2 Done when

Light:
- [x] `pnpm --filter @eventpulse/dashboard build` produces `dist/`. *320 kB JS (102 kB gzip); no MSW code in it.*
- [x] `make typecheck` and `make lint` pass with the new package. *No lint findings in `apps/`.*
- [x] A smoke test renders the shell through `renderWithProviders`; an MSW-backed test proves `prepareHeaders` sends the key and a `401` dispatches `auth/keyRejected`; the DevTools sanitizer blanks a ticket (unit test). *14 tests.*
- [x] `make envoy-validate` passes with the `/` route, and Stage 7's edge test expects the new `/` behaviour.
- [x] Mock mode in a real browser: `make dashboard-mock`, key gate, the shell, the MSW worker answers `/v1/realtime/status`, nothing in `localStorage`, no console errors.

Deferred:
- [ ] D-0.1 (Appendix C, and [stage-9-deferred-runs.md](stage-9-deferred-runs.md)): `curl :8080/` serves the dashboard through the edge.

### 0.3 Implementation notes

- **Versions:** React 19.3, Redux Toolkit 2.16, react-redux 9.3, MSW 2.15, Vite 8.3 with `@vitejs/plugin-react` 5.2,
  Vitest 4.1, jsdom 27, uPlot 1.6.32. `@playwright/test` is pinned to **1.60.0**, whose Chromium (revision 1223) is
  already in `~/.cache/ms-playwright`, so no browser is downloaded. MSW's postinstall (it only copies the worker
  file) is turned off in `pnpm-workspace.yaml` `allowBuilds`.
- **MSW layout:** `src/mocks/` (`handlers.ts`, `browser.ts`, `node.ts`; MSW's own convention), not `src/test/`. The
  worker file is generated into `mock-public/` (`msw init mock-public`). Vite serves that folder **only in mock
  mode** (`publicDir: false` otherwise), so a production build never ships a service worker. `main.tsx` imports
  the worker behind `import.meta.env.MODE === 'mock'`, so the production bundle has no MSW code (checked).
- **Store:** `combineSlices(api, authSlice).withLazyLoadedSlices<LazyLoadedSlices>()`. Features extend the
  `LazyLoadedSlices` interface and `inject` their slices. The listener middleware is prepended, `api.middleware`
  appended.
- **Key handling:**
  - Redux keeps `{ hasKey, label, rejected }`. `label` is a name the user types; it is never derived from the key.
  - A `401` from any endpoint dispatches `keyRejected('bad_key')`. The listener then clears the stored key and
    resets the RTK Query cache. That reset also drops the failing query's own entry, so its caller sees an
    uninitialised result; the test reads the outcome from the auth state.
- **Lint:** oxlint, not ESLint (the repo's linter). `apps/dashboard/.oxlintrc.json` is picked up as a nested config.
  - It turns on the react, react-hooks, jsx-a11y and import plugins and `no-console`.
  - `no-restricted-imports` forbids `useSelector` / `useDispatch` / `useStore` from `react-redux` everywhere except
    `src/app/hooks.ts` (checked with a probe file).
  - `make lint` and `make lint-console` now include `apps`.
- **Protocol package:** the dashboard compiles its source directly (Vite alias plus a tsconfig `paths` entry; no build
  step). Under the app's stricter flags two lines failed, and both were fixed without changing behaviour (56 package
  tests and 226 gateway tests still pass):
  - `noUncheckedIndexedAccess`: the regex groups in `parseEventId`;
  - `erasableSyntaxOnly`: a parameter property in `ClockOffset`.
- **Edge `/` route:**
  - **Only `GET /` and `GET /assets/*`** go to the dashboard upstream. The views are hash routes, so no other server
    path is needed, and `/metrics`, `/healthz`, `/readyz`, `/debug/stats`, `/index.html` and `POST /` stay 404.
  - The upstream exists only in the compose values: `make dashboard-preview`, Vite preview on `:4173`, health check
    on `/` through a new optional per-upstream `healthPath`.
  - The Kubernetes values have no dashboard upstream, so the k8s render is unchanged and `/` is still 404 there. A
    dashboard image and Service come with the cloud work, Stage 7 or 8.
  - The plan assumed a Stage 7 test asserting 404 on `/`. There is none: the only one checks `/metrics`. So
    `tests/realtime/test/edge.e2e-spec.ts` now asserts every internal path above is still 404 (typechecked; it runs
    in D9.3 / D-0.1).
- **Make targets:** `dashboard-dev`, `dashboard-mock`, `dashboard-build`, `dashboard-preview` and `dashboard-test`
  exist now, and `test-all` runs `dashboard-test`. `dashboard-e2e` and `dashboard-perf` come with the specs in steps
  7 and 8.
- **Tailwind CSS** (added after the first pass of step 0, at your request: the frontend uses Tailwind from the start):
  - v4.3 with `@tailwindcss/vite`; no `tailwind.config.js` and no PostCSS config (v4's CSS-first setup).
  - `src/styles.css` is `@import 'tailwindcss'`, the design tokens in `@theme` (`canvas`, `panel`, `line`, `ink`,
    `muted`, `accent`, and the status colours `live`, `stale`, `bad` that step 3 uses), and the body base. Every
    other style is a utility class in the component.
  - Shared primitives `Button` (variants `default`, `primary`, `link`; the active tab via
    `aria-[current=page]:`) and `Input` live in `src/components/ui.tsx`.
  - The key gate's labels now point at their inputs with `useId` + `htmlFor` (jsx-a11y could not see a custom input
    inside a `<label>`).
  - The production CSS is 9.4 kB (2.8 kB gzip), with only the classes in use.
  - The Prettier class-sorting plugin was left out: the repo has no shared Prettier setup.
- **Design system** (redone at your request: modern, distinctive, not generic):
  - The direction is "strip chart" (docs/dashboard.md). I rejected a first idea, dark petrol with one cyan accent,
    because it is the near-black-plus-neon look of most generated dashboards. A chart recorder's graph paper and pen
    ink is the vernacular of measuring a signal over time, which is what EventPulse shows.
  - `src/components/Trace.tsx` draws the pen trace from a seeded, deterministic series: steady traffic, one spike,
    then recovery. It scales from zero, so the spike's height is honest.
  - Its draw-in is a clip that grows from the left. A `stroke-dashoffset` animation broke under
    `vector-effect: non-scaling-stroke`, which measures dashes in screen pixels.
  - Fonts are self-hosted variable fonts. `unicode-range` subsets mean a Latin page loads about 175 kB of fonts.
  - Things caught in screenshot review and fixed:
    - the trace ended at the content edge;
    - steady traffic was pinned to the bottom edge;
    - the tab underline never measured (the tabs mounted after the key gate, so they now measure in their own
      component);
    - phone header overflow (the tabs now get their own row);
    - the tab focus ring was clipped by the scrolling tab row (now inset).
  - 3 tests for the trace.
- **Launch config:** `.claude/launch.json` has a `dashboard-mock` entry so the mock app can be opened in the desktop
  app's browser pane.

---

## Step 1: Connection layer (client duties for S9-F1, F3, F4, F5, F6)

**Requirement (from the server plan's hand-offs):**
- fetch a ticket, connect over WS or SSE, and subscribe;
- handle every close code through `closeAction`;
- back off with jitter and honour the floors (`slow`, `Retry-After`, `goaway`'s `reconnect_after_ms`);
- resume with the last seqs, detect gaps with `SeqTracker`, and request a resync (retrying `resync_limited`);
- treat 2 heartbeats of silence as offline;
- keep a clock offset for data age.

No React and no Redux in this step: the core is plain TypeScript with injected dependencies, so it is tested without a
store and wrapped by the realtime middleware in step 2.

### 1.1 Build

- Ticket: the RTK Query mutation `issueTicket` in `src/features/realtime/realtimeApi.ts`
  (`builder.mutation` on `POST /v1/realtime/ticket`, no tags, no cache). The core receives it as
  `getTicket: () => Promise<TicketResult>`, which the middleware builds from
  `dispatch(realtimeApi.endpoints.issueTicket.initiate(undefined, { track: false })).unwrap()`. A `401` maps to
  `bad_key` (stop); a `429` waits `Retry-After`.
- `transport.ts`: `interface Transport { open(url, onFrame, onClose); send(frame); close() }`.
  - `ws.ts`: one `WebSocket`, JSON frames.
  - `sse.ts`: `EventSource` on `?subs=`, with `withCredentials` off and the cookie same-origin. It handles the `close`
    event (protocol §5) and turns the subscription list into a new connection whenever it changes (protocol §4.4).
- `backoff.ts`: full jitter, `min(cap, base * 2^n) * random()`, with base 500 ms, cap 30 s, and a floor from the last
  close reason. It resets after 30 s of being connected, not on connect, so a crash loop never fast-reconnects.
- `connection.ts`: a small state machine.

  ```
  idle -> ticketing -> connecting -> open(hello) -> live
                ^                                  |
                +---- backoff <---- closed <-------+
  ```

  - It keeps every subscription's spec and `SeqTracker`, so a reconnect re-subscribes and resumes (protocol §6.3).
  - On `gap` it sends `resync` and marks the series as resyncing (step 3 shows it).
  - It handles `goaway`.
  - The offline timer is reset by every frame, pong or heartbeat.
  - `ClockOffset.observe` runs on every frame that has a `ts` or a `server_time`.
  - Events go to one sink: `onFrame(frame)`, `onState(state)`. The realtime middleware (step 2) is the only listener.
  - Timers, `random`, `WebSocket`/`EventSource` constructors and the ticket function are injected, so tests use fakes.
- `mock.ts`: a fake gateway that runs in the page.
  - It sends `hello`, a `status` every 5 s, and snapshots and updates at `rate_hz` for synthetic types, plus alerts and usage.
  - Every frame is built from the protocol package's types, so a protocol change breaks the mock's typecheck.
  - Scripted faults, driven by `?mock=` flags and a dev panel:
    - `stall` (status `stalled`, data stops);
    - `idle`;
    - `drop` (skip a seq, which forces a gap);
    - `kill` (close 1012 after `goaway`, then come back);
    - `slow` (close 4009);
    - `flood` (raise the per-subscription input rate to show conflation; the frame rate stays capped).
  - `make dashboard-mock` runs the whole UI with no backend. This is how the dashboard gets seen on this machine.

### 1.2 Tests (light, Vitest)

- `closeAction` mapping is respected for every code in `CloseCode`. A table test asserts the next state and the delay floor.
- Backoff:
  - the jitter stays within bounds;
  - the floor follows the close reason;
  - the counter resets only after a stable period;
  - 1,000 simulated clients killed at once spread their reconnects over the window (a histogram check, U3's client half).
- Resume and resync:
  - after a reconnect the `subscribe` frames carry `resume` with the last seq;
  - `resumed` continues the sequence;
  - `resync` replaces the series;
  - a skipped seq triggers exactly one resync request;
  - `resync_limited` is retried after its interval.
- Offline: no frame for 2 × `heartbeat_ms` means `offline`; a heartbeat alone keeps the connection online.
- Ticket expired or `4012` means a new ticket and a reconnect; `4003` means stop and no retry.
- The key never appears in a URL, a thrown error message, or the debug log.
- SSE: the subscription list goes into `subs=`, a change opens a new connection, and the `close` event maps to the same
  action as the WS close code.
- Every fault mode of the mock is driven through `connection.ts`, so the mock doubles as the test harness.

### 1.3 Done when

Light:
- [x] All tests above pass.
- [x] `make dashboard-mock` connects and shows raw frames in a debug view.

Deferred:
- [ ] D-1.1: against the real gateway through the edge, WS and SSE both reach `live`.
- [ ] D-1.2: `docker restart` of one gateway; the client reconnects within the backoff window, never stops. *(Corrected
  while building: a restarted process has a new boot, so the protocol answers a snapshot "other instance", not a
  resume; resume without a snapshot is for a dropped network or a `4009` on the same process, covered by the tests.
  The original wording was: reconnects with resume, without a full snapshot, within the backoff window.)*

### 1.4 Implementation notes

- **Files:**
  - `src/realtime/`: `transport.ts`, `ws.ts`, `sse.ts`, `backoff.ts`, `connection.ts`, `mock.ts`.
  - `src/features/realtime/`: `realtimeApi.ts` (the `issueTicket` mutation and `ticketFetcher`), `FramesDebug.tsx`
    (`#/debug`, a view with no tab) and `MockFaults.tsx`.
  - Docs: [docs/dashboard.md](../dashboard.md#the-realtime-connection).
- **Interface, as built:**
  - `Transport.open(req, callbacks)` takes `{ticket, subs, lastEventId}` and `onOpen` / `onFrame` / `onClose(code |
    undefined)`. The plan's `open(url, ...)` became a request object because SSE needs the subscriptions and the
    resume id at open time.
  - `bidirectional` tells the core whether it can send frames (WebSocket, mock) or must reopen (SSE).
  - The URLs are always the page's own origin: the ticket response's absolute `ws_url` / `sse_url` are not used.
- **Subscription shape:** the core's `SubscribeSpec` is a union, `aggregates` with metric / window / types, or
  `alerts` / `usage` with none. Found by the mock: the gateway's parser refuses `metric` on those channels, and
  the protocol type `SubscribeFrame` (the normalized form) had hidden it.
- **4010 follows the table.** It reconnects with a new ticket; the ticket's `401` then stops the connection as
  `bad_key`. A special-cased stop was written first and removed: one table decides, as the requirement says.
- **Bug found in the browser:** `goaway`'s `reconnect_after_ms` was counted from the close, so the client waited
  twice. It now counts from the goaway frame (`goawayUntil`). A test pins both cases (closed at once, and closed
  3 s into a 4 s delay).
- **Liveness:**
  - A browser sees neither WebSocket ping frames nor SSE comments, so on WebSocket the client sends `ping` at half
    the heartbeat.
  - On SSE the gateway's 5 s `status` is the signal (§9 sends it on every connection).
  - The watch runs every second; offline is no frame for 2 × `heartbeat_ms`.
- **SSE gap:** a one-way stream cannot ask for a resync, so a gap reopens the stream (fresh snapshots, no
  `last_event_id`), batched with subscription changes (50 ms).
- **Mock gateway** (`mock.ts`):
  - Every frame is typed by the protocol package, and client frames go through `parseClientFrame`.
  - It keeps the gateway's rules that the client can observe: resume within a boot for 30 s with a 64-frame ring,
    the 2 s `resync_limited`, `idle`, status on every pipeline change.
  - `kill` moves to a new boot at once, so reconnects reach "another instance" (as through the edge).
  - It is loaded with `import()` only in mock mode, so a production build does not contain it.
  - Traffic: five types, minute buckets for 24 h of history.
- **Tests:** 37 new (54 in all):
  - `backoff.spec.ts` (6), including 1,000 clients spread evenly over 50 ms buckets;
  - `connection.spec.ts` (20): every `CloseCode`, ticket errors, goaway, connect timeout, offline, clock, resume,
    gap, server resync, `resync_limited`, unsubscribe, and every mock fault;
  - `transports.spec.ts` (8): WS and SSE wire details, SSE reopen and resume;
  - `realtimeApi.spec.ts` (3): with `?debug=1` on, the key is in no URL, log line, thrown error or state through a
    whole connection.
- **Checked in the browser (mock mode):**
  - connect and stream;
  - "Lose one update": seq 35 skipped, 36 held back, one resync, snapshot 37 "because client";
  - "Restart the gateway": goaway with 524 ms, reconnect 0.94 s later, snapshots "because other instance".


---

## Step 2: Redux side of the stream (S9-F9, the render half)

**Requirement:** never render on every message. Frames reach Redux as one batched action per animation frame at
most 10 times per second, memory is bounded, and hidden tabs do no render work (section "Redux and a high-rate
stream").

### 2.1 Build

- `features/realtime/realtimeActions.ts`, all made with `createAction` and typed payloads:
  - `realtime/start` and `realtime/stop`;
  - `realtime/subscribe` and `realtime/unsubscribe` (spec);
  - `realtime/connectionChanged` (state, attempt, `retryInMs`, close code, instance);
  - `realtime/framesFlushed` (batched cells, removes, snapshots and resyncs, alerts, usage, status);
  - `clock/ticked` (gateway-now).
- `features/realtime/frameBuffer.ts`: a plain class. `add(frame)` keeps the latest cell per key (the browser's own
  conflation). Snapshots and resyncs replace any pending cells of their subscription. `remove` deletes. `drain()`
  returns one payload. It does no Redux and no React work.
- `features/realtime/realtimeMiddleware.ts`: `Middleware<{}, RootState>`.
  - It creates the step 1 core on `realtime/start` and closes it on `realtime/stop`.
  - It forwards `subscribe` and `unsubscribe` to the core.
  - Core `onState` is dispatched straight away; `onFrame` goes into the buffer.
  - One `requestAnimationFrame` loop dispatches `framesFlushed` when 100 ms or more have passed and the buffer is
    not empty. A 500 ms timer dispatches `clock/ticked`.
  - `document.visibilitychange` (hidden) stops the rAF flush and keeps the socket and the buffer. On show it runs
    one catch-up flush.
  - Views do not open the connection. Views declare subscriptions with a `useRealtimeSubscription(spec)` hook (it
    dispatches subscribe on mount and unsubscribe on unmount, with ref-counting for the same spec).
- Slices, each made with `createSlice` and injected with `combineSlices(...).inject`:
  - `connectionSlice`: state, attempt, retry time, last close, transport, instance, `hasKey`.
  - `statusSlice`: pipeline, watermark, `last_probe_at`, clock offset, gateway-now, idle per series.
  - `seriesSlice`: `createEntityAdapter<Series>({ selectId: s => s.key })`.
    - A `Series` is `{ key, type, metric, window, t: number[], v: number[], dts, removed?, resyncing? }`.
    - The `framesFlushed` case appends and trims to `SERIES_CAP` with a helper `pushCapped`.
    - A snapshot or resync replaces `t` and `v`.
  - `alertsSlice`: entity adapter keyed by alert id, sorted with firing first.
  - `usageSlice`: per-tenant samples capped at `window_s`.
- Selectors live with their slice, and derived data is made with `createSelector`.
  - `selectSeriesColumns(key)` gives uPlot's `[t[], v[]]` and changes identity only when that series changed.
  - `selectTopTypes`.
  - `selectUiState(key)` uses the protocol package's `uiState` (step 3).
  - Parameterised selectors use a factory and `useMemo` per component, following the Reselect usage guide.
- `listenerMiddleware` reactions:
  - `connectionChanged{code:4010}` clears credentials and shows the key gate;
  - `connectionChanged{code:4003}` stops and shows "no access".

  Step 5 adds the alert-history invalidation.

### 2.2 Tests (light)

- Reducers as pure functions:
  - `pushCapped` never exceeds `SERIES_CAP` and keeps order;
  - a snapshot replaces the series;
  - `remove` deletes the entity;
  - a resync sets and then clears `resyncing`.
- Frame buffer: 1,000 updates to one key between flushes give one cell with the last value; a snapshot that arrives
  after pending updates wins.
- Middleware on a real `setupStore()`, with a fake rAF, fake timers and the mock transport:
  - **400 frames per second in gives at most 10 `framesFlushed` dispatches per second.** An action-counting test
    middleware does the counting.
  - A hidden tab gives 0 flushes; showing it again gives 1 flush with the latest values.
  - `realtime/stop` closes the transport and clears the timers (no leaks across tests).
- **The "no render per message" rule, tested.** `renderWithProviders` of the Overview under the same flood, with
  React `<Profiler>`: at most about 10 commits per second for the subscribed components, and none for components
  whose selector output did not change.
- Memoization: `selectSeriesColumns(key)` returns the same reference when another series changed.
- Bounded memory: after 100,000 simulated frames, every series has at most `SERIES_CAP` points and the entity count
  equals the subscribed keys.
- Serializable state: the store runs with RTK's `serializableCheck` on in every test; a non-plain value in state
  fails the test.

### 2.3 Done when

Light:
- [x] All tests above pass.
- [x] Mock `flood` mode in the browser: at most 10 `framesFlushed` per second. *Read from `#/debug`'s "Store updates"
  counter (the middleware's tap), since the perf overlay is step 7: 8 per second for 8 frames in.*

Deferred:
- [ ] Covered by step 7's runs; nothing extra.

### 2.4 Implementation notes

- **Files:**
  - `src/features/realtime/`: `realtimeActions.ts`, `frameBuffer.ts`, `realtimeMiddleware.ts`,
    `useRealtimeSubscription.ts`, `connectionSlice.ts`, `statusSlice.ts`.
  - `src/features/series/`: `seriesSlice.ts`, `selectors.ts`.
  - `src/features/alerts/alertsSlice.ts`, `src/features/demo/usageSlice.ts`.
- **Slices are not lazily injected.** The five stream slices are in `combineSlices` from the start, because the
  middleware dispatches into them from the first frame. Lazy `inject` stays for view-only slices (Explore, ...).
- **Actions as built:**
  - Besides the plan's list: `realtime/statusReceived` and `realtime/idleReceived` (low rate, dispatched at once),
    and `realtime/subscriptionEnded`.
  - `unsubscribe` is ref-counted in the middleware, so data leaves the store only when the last user leaves
    (`subscriptionEnded`), not on every `unsubscribe`.
- **Flush:**
  - Each subscription gets one batch per flush, applied as snapshot, then removes, then upserts.
  - Resyncing state travels in the batch, so it changes in the same commit as the snapshot that ends it.
  - `framesFlushed` carries only plain data, and `serializableCheck` is on in every test.
- **Immer cost, found by the bounded-memory test:**
  - Point-by-point `push` plus `splice` on proxied arrays at the cap took 86 ms per flush of 100 cells (86 s for
    100,000 frames).
  - Each touched series is now rebuilt once as plain arrays and assigned to the draft: 0.49 s for the same 100,000
    frames, with the dev checks on.
  - The ring-buffer fallback in "Redux and a high-rate stream" was not needed.
- **Liveness input:** the core exposes `sinceLastFrameMs()`; `clock/ticked` carries it with gateway-now and the
  offset, for step 3.
- **Type cycle:** the middleware takes a structural `ThunkDispatch`, not `AppDispatch`. `AppDispatch` is derived
  from the store that contains this middleware, and the cycle had collapsed `AppDispatch` to plain actions. Test-only
  middleware (`setupStore(state, { before })`) is prepended with a cast that keeps the chain's dispatch types.
- **Shell:** `App` dispatches `realtime/start` once there is a key and `realtime/stop` when it unmounts. The listener
  stops the connection on `keyRejected` and `signedOut`. A revoked key reaches `keyRejected` through the reconnect's
  ticket `401` (step 1's table), so the plan's separate `4010` listener is not needed. `4003` stops in the core and
  shows in `connection.stopReason`.
- **Tests:** in tests and mock mode the middleware's default transport is the in-page mock gateway, so the App tests
  open a real (mock) connection. A new App test: a wrong key is refused on the first ticket request and returns to
  the gate.
- **`#/debug`** now reads connection state from the store and raw frames from `realtimeTap`, the middleware's debug
  tap (never Redux). It shows store updates and frames in per second.
- **The "no render per message" test** uses a minimal chart component (Overview is step 4): under 400 frames/s, the
  subscribed component commits 21 times or fewer in 2 s, and a component whose series did not change commits 0 times.
- **Browser check (mock, flood on):**
  - 8 store updates per second for 8 frames in, with rAF at 55/s.
  - In a hidden browser pane Chromium runs rAF at 1.5/s, and flushes follow it (1/s). That is the intended "no
    render work when nobody looks", and it also means perf numbers must come from a visible window (step 7).
- **Tests:** 19 new (73 in all):
  - `streamSlices.spec.ts` (12): `pushCapped`, the series, alerts and usage reducers, the buffer, the selectors;
  - `realtimeMiddleware.spec.tsx` (6): flush rate, hidden tab, state and clock, stop without leaks, ref-counting,
    restart, renders;
  - `App.spec.tsx` (+1).


---

## Step 3: Data age and connection status (S9-F8)

**Requirement:** a visible data-age indicator and connection status. The UI marks data as stale when updates stop,
instead of showing a flat line.

### 3.1 Build

- The state per series comes from `uiState(...)` in the protocol package, fed by:
  - pipeline status;
  - the newest `dts`;
  - `ClockOffset`;
  - `idle`;
  - the time of the last frame.

  It is a memoized selector, `selectUiState(key)`, over `statusSlice`, `connectionSlice` and the series. The
  selector is recomputed on each 500 ms `clock/ticked` even when no data arrives, because age grows without frames.
  The selector returns a small object `{ state, ageS }` and is compared with `shallowEqual`, so a badge re-renders
  only when its state or its displayed age (rounded to 0.1 s) changes.
- Components:
  - `ConnectionBadge`: live / reconnecting / offline / no access, plus the transport and the gateway instance from `hello`.
  - `DataAge`: "2.1 s" turns amber when stale and grey when offline or stalled.
  - `ReconnectBanner`: "Reconnecting in 3 s (attempt 4)", "Pipeline stalled since 12:03:10", "No new events since …".
  - `StaleOverlay`: greys a chart and shows its age.
- **The "no flat line" chart rule.** A series is never drawn past its newest real point:
  - the x-axis keeps moving with gateway time;
  - the line stops where the data stops, and the gap is shaded;
  - on `stalled` and `offline` the shaded gap is labelled.
- The UI table of protocol §9.2 becomes the component spec, one row per state.

### 3.2 Tests (light)

- `selectUiState` as a pure selector test over preloaded states, one case per row of the table.
- One component test per row of the §9.2 table, driven by `renderWithProviders` with a `preloadedState` and then
  through the mock:
  - `offline`, `unknown`, `stalled`, `lagging`, `no_new_data`, `stale`, `live`;
  - each shows the text and the style the table names.
- No flat line: with data stopping at t=10 s and time at t=30 s, the drawn path ends at t=10 s (canvas draw calls
  are captured through a spy on the chart adapter).
- The clock offset is applied: a gateway clock 5 s ahead does not show a negative or a 5 s age.

### 3.3 Done when

Light:
- [x] Tests pass.
- [x] Every state can be reached in `make dashboard-mock` from the dev panel. *(`#/debug`'s mock faults: stall,
  lagging, unknown, stop the traffic, delay the data, go silent, restart; each checked in the browser.)*

Deferred:
- [ ] D-3.1 ([deferred runs](stage-9-deferred-runs.md)): stop the processor. The UI goes from `live` to `stalled` within `GW_PIPELINE_STALE_MS` plus 5 s, then
  back to `live` after a restart (U11's honest half).
- [ ] D-3.2: kill the gateways. The UI shows `offline` within 2 heartbeats and recovers without a reload.

### 3.4 Implementation notes

- **Files:**
  - `src/features/realtime/uiState.ts`: `makeSelectUiState()` (per component) and `selectBanner`;
  - `src/components/status/`: `ConnectionBadge`, `DataAge` (with `useSeriesUi`), `ReconnectBanner`,
    `StaleOverlay`, `format.ts`;
  - `src/components/charts/`: `liveExtent.ts` (the rule as geometry) and `LiveLine` (a small SVG trace).
- **The selector** is a factory, `makeSelectUiState()`, not `selectUiState(key)`: one per component, so many
  badges do not evict each other's memo. It takes `{ sub, type? }`; without `type` it is the subscription as a whole
  (newest `dts` over its series). It returns `{ state, ageS, since }`, compared with `shallowEqual`:
  - `ageS` is rounded to 0.1 s, so a tick between two steps returns the same object and nothing re-renders;
  - `since` is the time the state names: the last probe (stalled), the last data (no new data), the last frame
    (offline).
- **Offline while not open.** The protocol's rule (no frame for 2 x heartbeat) is for an open connection. While the
  core is reconnecting or waiting to retry, the selector counts the silence as infinite, so values say "not
  connected" at once instead of after 30 s.
- **Banner** (`selectBanner`), first match: no access, reconnecting (with the retry time and the attempt),
  offline, stalled, lagging, unknown. The first connect is not a reconnect, so a page load shows no banner. "No new
  events" is not a banner: a quiet tenant is not a failure, so it shows on the value itself (`DataAge`), as the
  §9.2 table says.
- **The "no flat line" rule is geometry, not a chart feature.** `liveExtent()` gives the points inside the window
  (plus one to the left, so the line enters from the edge), where the data stops (`dts`, not the window start),
  and the shaded gap with its label (stalled, offline, stale, no new events; none when live, lagging or unknown,
  and none under 10 s). `LiveLine` draws it as SVG; step 4's canvas charts must use the same function. The plan's
  "canvas draw calls through a spy" became a test of the geometry and of the SVG path, because there is no canvas
  chart until step 4.
- **Colours:** amber `stale` (#b7791f) is 3.2:1 on the paper, too light for small text. New tokens `stale-ink`
  (#85560f, 5.6:1) for text and `stale-soft` for fills; the dot keeps `stale`. Banner text stays ink on every
  tint; red is only the dot and the tint, for the two real failures (no access, pipeline stalled).
- **Mock faults added** (`?mock=` or the buttons on `#/debug`): `lag` (status lagging, data keeps coming),
  `unknown` (status unknown), `late` (data stops but the gateway sends no `idle`: the client shows stale), `silent`
  (nothing at all on an open connection: offline, then the core's liveness timer reconnects). The mock's heartbeat
  is 5 s, so offline shows after 10 s instead of 30 s.
- **`#/debug`** got a live preview: the `agg` subscription's types as `LiveLine`s inside `StaleOverlay`, with
  `DataAge`. The real views come in step 4.
- **Browser check (mock, every fault):** live, stalled (banner with the time, charts grey with "Pipeline stalled,
  13 s old", labelled gap), lagging and unknown (banner, values not greyed), late (stale in amber after 10 s, gap
  "No data"), stop the traffic ("No new events since 00:00:40", no banner), silent (offline at 10 s, then
  "Connection lost. Reconnecting."), restart (reconnects); each recovers to live. No console errors.
- **For step 4 (found here):** the newest window is still being counted, so its point drops toward zero, which
  during a stall looks like a crash. The value is true, but the chart should mark the open window (`f: false`,
  not stored in the series yet): draw its segment dashed, or end the solid line at the last final window.
- **Tests:** 19 new (92 in all): `uiState.spec.tsx` (18: one per §9.2 row, offline while reconnecting, first
  match, identity between ticks, the clock offset, the banner, the gap geometry, the four components) and one mock
  test for the new faults.


---

## Step 4: Overview view (S9-F7) and the chart library (ADR 0038)

**Requirement:** live throughput by event type, top types, and freshness.

### 4.1 Build

- Subscription: `useRealtimeSubscription({ channel: 'aggregates', metric: 'count', window: '1m', types: '*',
  top: 8 })` plus `__total__` (server plan 7.6, protocol §4.6). Data comes from `selectSeriesColumns` and
  `selectTopTypes`.
- Throughput chart:
  - one canvas line chart;
  - top 8 types plus `__other__`, with `__total__` as a bold line;
  - stable colours per type, so a type keeps its colour when its rank changes.
- Top-types table: type, count in the last window, a sparkline from the capped series, and the share of the total. Rows are
  keyed by type and reorder at most once per second, so the table does not jump on every commit.
- Freshness panel:
  - gateway pipeline status;
  - `watermark_ms` and p50/p99 freshness from `GET /v1/realtime/status`, via the RTK Query endpoint
    `getRealtimeStatus` in `overviewApi.ts` with `pollingInterval: 10_000` and `skipPollingIfUnfocused: true`;
  - the data age of `__total__`.
- **ADR 0038: chart library.**
  - Build the throughput chart twice: once with uPlot (canvas), once with Recharts (SVG).
  - Feed both the same mock `flood` through the same store and selectors, so only the chart differs. Measure frame
    rate, commit time and memory with step 7's overlay, first in the mock and then with CPU throttling.
  - Record the numbers you can get here (mock, no throttling) and mark the throttled numbers as deferred (D-4.1).
  - Keep the losing implementation behind `?chart=svg`, because U8 needs both.

### 4.2 Tests (light)

- The view subscribes with exactly the spec above (asserted on the mock's received frames), and unmounting it
  unsubscribes.
- The freshness panel renders the MSW status response and refetches on the polling interval (fake timers).
- `__other__` and `__total__` are present and labelled.
- Colour stability: a type keeps its colour when its rank changes.
- The table reorders at most once per second under a flood.
- A remove frame takes a type out of the chart and the table.

### 4.3 Done when

Light:
- [x] Tests pass.
- [x] ADR 0038 written with the mock numbers.
- [x] The view runs in `make dashboard-mock`.

Deferred:
- [ ] D-4.1 ([deferred runs](stage-9-deferred-runs.md)): ADR 0038's throttled-CPU numbers (Chromium 4×, then 6×).
- [ ] D-4.2: with `make demo SCENARIO=steady`, the Overview shows the three demo tenants' traffic.

### 4.4 Implementation notes

- **Files:** `src/features/overview/`: `Overview.tsx`, `ThroughputPanel.tsx`, `UplotChart.tsx`, `RechartsChart.tsx`
  (lazy, `?chart=svg`), `chartModel.ts`, `throughput.ts` (the selector), `TopTypesTable.tsx`, `FreshnessPanel.tsx`,
  `overviewApi.ts`, `colorBook.ts`, `hooks.ts`, `specs.ts`. ADR: [0038](../adr/0038-dashboard-chart-library.md).
- **Subscriptions:** two specs, `ov-top` (`types: ["*"], top: 8`) and `ov-total` (`types: ["__total__"]`): protocol
  §4.6 sends `__other__` with `top` but never `__total__`, so "plus `__total__`" is a second subscription.
- **Deviation: the total is its own strip, not a bold line in the chart.** With one y-axis, a line several times
  larger than any type (about 12,000 per minute against 300-4,000) pressed every type into the bottom fifth of the
  chart. The panel is two charts on one time axis: "All types" (104 px, no time labels) above the types chart (300 px).
  Same data, same colours, still one figure.
- **The open minute** (found in step 3): the newest window is still being counted, so its value is low and looked like
  traffic collapsing. `selectThroughput` cuts open windows (`ws + window > dts`) from the solid line and returns them as
  a dashed `tail` from the last closed point. The tooltip says "so far". The table's "Last minute" and its ranking
  use the last closed window, and the sparklines (`LiveLine windowMs`) leave the open window out. The series slice did
  not need the cells' `f` flag: `dts` already says how far the data goes.
- **Colours:** eight pen inks validated as a categorical set on the sheet (adjacent CVD ΔE >= 10.0, normal-vision
  ΔE >= 16.7, every ink >= 3:1; no red, which is the alarm colour). `ColorBook` hands out slots in fixed order and keeps
  them: a type keeps its colour while present and gets it back on return if still free. "All types" is ink (bold),
  "Other types" graphite (dotted). The legend and the table are HTML, so identity is never colour alone.
- **The table** reorders at most once a second (`useThrottled` on the `top` list); rows are keyed by type. Share is
  the type's last closed minute over All types' value for the same minute.
- **Freshness panel:** pipeline from the stream (instant), watermark and p50 / p99 from `GET /v1/realtime/status`
  (`getRealtimeStatus`, polled every 10 s while focused), and All types' data age. Wording for users: "Event to chart,
  typical / slowest 1%", "Complete up to".
- **Mock changes:** 12 types (was 5) with slow drift, so `top: 8` has an `__other__` and the membership changes every
  few minutes; `top` is now ranked as the protocol says (the newest final minute) and recomputed on every update with
  `top_changed`; ingest adds traffic for the time that really passed, because a background tab ran the timers late and
  the counts dipped.
- **Tests:** jsdom gets a no-op canvas context, `Path2D` and `matchMedia` (uPlot needs them); tests read the chart
  through its model, legend and table. The plan's "assert on the mock's received frames" is done by wrapping the mock
  transport's `send`.
- **ADR 0038 numbers (mock flood, no throttling):** uPlot 0.3 ms main-thread time per store update and no long tasks;
  Recharts 9.3 ms per update, 32 long tasks in 10 s (2.5 s, longest 98 ms), heap 60 -> 105 MB. Frame rate in the
  browser pane depends on whether the window is in view, so it is not in the evidence; D-4.1 takes it in a visible
  window with throttling.
- **Bundle:** main chunk 145 KB gzip (uPlot about 22 KB of it); Recharts is a separate 106 KB chunk loaded only by
  `?chart=svg`. No mock code in the build.
- **New dependency:** `recharts` 3.11 (for the comparison and U8).
- **Tests:** 9 new (101 in all): `overview.spec.tsx` (8: the two specs and unsubscribe, labels, the open-minute tail
  and y-axis top, colour stability and a newcomer's colour, a remove leaving chart and table, `ColorBook`, the
  throttled order, the freshness panel's polling) and one mock test for the changing top.


---

## Step 5: Alerts and Explore views (S9-F7)

### 5.1 Build

- **Alerts:**
  - the live table comes from `alertsSlice`, which the `alerts` channel fills through `framesFlushed`:
    - firing alerts first, then those resolved within the window;
    - each row shows rule, state, since, value vs threshold, and a link to Explore at that time;
  - the history below it comes from `alertsApi.ts`:
    - `getAlertHistory` is a **`builder.infiniteQuery`** on `GET /v1/alerts/history`;
    - `getNextPageParam` returns the response's `next_cursor` (signed, bound to `from`, `to`, `rule_id`; `null` ends paging), the page size is `limit: 100`, and `maxPages: 2` keeps at most 200 rows in the cache;
    - it `providesTags: ['AlertHistory']`;
  - a `listenerMiddleware` effect invalidates `AlertHistory` when an alert resolves on the live channel, so the
    history refetches without polling. The effect is debounced to once per 5 s with `cancelActiveListeners` and
    `delay`;
  - rules come from `getRules` on `/v1/rules`, with `providesTags: ['Rules']` and `keepUnusedDataFor: 300`;
  - a firing alert also shows in the global banner from any view (a selector over `alertsSlice`).
- **Explore:**
  - the time range picker has presets (15 m, 1 h, 6 h, 24 h, 7 d) and a custom from/to in UTC, shown in local time;
  - `exploreSlice` holds the range, types, metric and window, synced both ways with the URL hash, so a link from an
    alert opens the right range;
  - endpoints in `exploreApi.ts`, all injected with `api.injectEndpoints`:
    - `getTypes`: `/v1/types`, `providesTags: ['Types']`, `keepUnusedDataFor: 300`;
    - `getAggregates`: `/v1/aggregates`;
    - `getTopTypes`: `/v1/aggregates/top-types`;
  - `getAggregates` sends `max_points` set to the chart's pixel width (server plan 7.6), and shows a note when the
    server downsampled;
  - the custom range input is debounced (300 ms) before it becomes the query argument;
  - RTK Query does the rest:
    - an argument change starts a new request and the hook only ever shows the current argument's data;
    - the previous data is kept and dimmed while fetching (`isFetching` vs `isLoading`);
    - an identical argument is served from the cache;
  - errors come through the shared `ApiError` shape:
    - 400: a bad range, shown at the field;
    - 429: "slow down", honouring `Retry-After`;
    - 503: "query service unavailable", with `refetch()`.
  - In mock mode the MSW handlers serve these endpoints, so the view works with no backend.

### 5.2 Tests (light, MSW at the network layer)

- Alerts:
  - snapshot-then-update ordering in the slice, and a resolved alert moves down;
  - the infinite query loads the next page on "more" and never keeps more than 200 rows;
  - a resolve on the live channel triggers exactly one history refetch (MSW request count);
  - the banner appears.
- Explore:
  - each preset produces the right `from`/`to` in the request (asserted in the MSW handler);
  - `max_points` is sent;
  - a slow response for an old range never replaces the newer range's data: an MSW `delay` races the two;
  - each error status shows its message;
  - the URL hash round-trips through `exploreSlice`;
  - a second identical query makes no request (cache hit).

### 5.3 Done when

Light:
- [x] Tests pass.
- [x] Both views run in mock mode on the MSW browser worker, with the handlers shared with the tests.

Deferred:
- [ ] D-5.1: real alerts. The `orders spike` rule fires during `SCENARIO=spike` and resolves after it.
- [ ] D-5.2: consistency. After quiet time, the Overview values for the last complete window equal Explore's (the
  Query API) for the same window (PRD §7 "Consistency").

### 5.4 Implementation notes

- **No `max_points`: a correction to 5.1.** The query API has no `max_points` parameter and does not downsample. It
  answers 400 `too_many_points` (with `points`, `max_points` and `suggested_window`) when windows x types would pass
  20,000. So Explore:
  - picks the window itself (`autoWindow` in `range.ts`): the finest of `1m` / `1h` whose points fit the range limit,
    two points per chart pixel and the 20,000 limit (`5m_s1m` is a smoothing choice, never automatic);
  - on `too_many_points`, re-asks with `suggested_window` for that exact range and types, and says so above the chart;
  - the test asserts the two requests (`1m` then `1h`) and that `max_points` is never sent.
- **`ApiError` gained `reason` and `body`.** The API's `reason` (e.g. `too_many_points`) and the parsed JSON body, so a
  view can read `suggested_window` without parsing again. Transport errors have both `null`.
- **Mock HTTP data is generated apart from the live mock.** `src/mocks/data.ts` makes deterministic aggregates (a
  daily curve with noise, per-minute counts up to 6 h, hourly beyond), four rules and 30 days of alert transitions. The
  handlers validate like the API (zone required, range limits, `too_many_points`, a cursor bound to its query). Live
  values in the mock gateway and stored values here come from the same per-type rates (`rateAt`), so they look alike
  but are not the same numbers; D-5.2 checks the real consistency.
- **One alerts subscription for the whole shell** (`ALERTS_SPEC`), held by `App` while signed in, so the firing banner
  shows on every view. The debug page names the same spec (subscriptions are ref-counted, so it is shared).
- **History refresh:** a listener on `framesFlushed` alerts upserts with a `RESOLVED` transition (not snapshots):
  `cancelActiveListeners()`, `delay(5000)`, then `invalidateTags(['AlertHistory'])`. A burst of resolves is one
  refetch, 5 s after the last.
- **History range:** the last 7 days up to the minute the view opened, fixed, so the cursor stays valid. With
  `maxPages: 2` the newest page leaves when a third is loaded; the view says so and offers "Back to newest", which
  moves the range to now.
- **Explore and the URL:** the store is the source while the view is open; user actions write the hash with
  `replaceState`. On load (a link, back / forward) the hash loads into the store in a layout effect, and the view
  renders nothing until they match, so a link from an alert never sends the default view's requests first (tested).
- **Presets end at the next whole minute** after now, so the same preset within a minute is one cache entry, and the
  range moves on with the clock (a timer on each minute boundary).
- **429** shows "Too many requests. Trying again in N s." and refetches after `Retry-After`; **503 / 504 / network**
  show their message with "Try again" (`refetch()`); a 400 range error shows at the range fields.
- **Time axis:** ticks now adapt to the span and width (1 min up to 2 days, aligned to the viewer's local clock), with
  weekday or date labels over days. The Overview uses the same code.
- **Narrow screens:** the alert tables scroll sideways in their own box. A screen-reader-only cell is absolutely
  positioned, so the box is `relative`, or it widens the page. The Explore links carry an `aria-label` ("Explore
  <rule>").
- Bundle: main chunk 153 KB gzip (145 KB at step 4).

---

## Step 6: Demo panel (S9-F10, browser half)

### 6.1 Build

- The `usage` channel, per tenant:
  - accepted, rate-limited and payload-rejected per second, drawn as stacked bars with a 120 s window (`window_s`
    from the snapshot);
  - a `null` sample is drawn as a gap labelled "usage unavailable", never as 0 (protocol §4.7);
  - the daily totals come from RTK Query: `getUsage` on `/v1/usage`, `providesTags: ['Usage']`, polled every 30 s
    while the Demo view is open.
- Tenant switcher, for the demo only: paste several keys (one per tenant) to watch `noisy` next to `acme`.
  - A ticket is tenant-scoped (protocol §3), so each key gets its own connection.
  - The realtime middleware keeps a map of connections by tenant label.
  - State is keyed by tenant (`usageSlice` by tenant, series keys prefixed by the tenant label).
  - The keys themselves stay in `credentials.ts`, never in Redux.
- Scenario phase markers:
  - `demo_marker` events (written by `tools/demo`) show as vertical lines with their label on the Overview and usage
    charts;
  - phases also come from the timeline `make demo` prints (server plan 10.6).
- A "video mode" layout: Overview, usage and alerts on one screen at 1920×1080, large type and no debug controls,
  matching the scenes in `docs/demo-script.md`.

### 6.2 Tests (light)

- `null` usage renders as a gap.
- Two tenants mean two connections and no mixing of data.
- Markers render at the right x.
- Video mode hides the debug controls.

### 6.3 Done when

Light:
- [x] Tests pass.
- [x] Mock mode has a scripted "noisy tenant" timeline that shows the scene.
- [x] `docs/demo-script.md` gets the dashboard column (what is on screen per scene) in place of the Grafana fallbacks.

Deferred:
- [ ] D-6.1: the rehearsal. `make demo SCENARIO=full` with the dashboard in video mode, through all five scenes.
  This is the server plan's D10.5.

### 6.4 Implementation notes

- **Watched tenants: usage only.** A watched tenant gets its own connection (a ticket is tenant-scoped) with one
  subscription, its `usage` channel. That is what the noisy-neighbour scene shows; the signed-in tenant keeps the
  throughput, alerts and data age. So only usage is keyed by tenant (`usageSlice.byTenant`, `''` for the signed-in
  one); the series keys need no tenant prefix (no other tenant's series ever reaches the store).
- **Keys stay out of Redux.** Watched keys live in `services/tenantKeys.ts` (memory and sessionStorage, like the main
  key). Actions and endpoint arguments carry the label. A request names its tenant in an internal header
  (`x-ep-tenant`, `forTenant()`); the base query swaps it for that tenant's `Authorization` and never sends the header.
  A watched tenant's 401 does not sign out (only the signed-in key's does); its panel says "Key rejected". Signing out
  forgets every watched key; a reload restores the watched tenants from the tab's storage.
- **Middleware:** `tenantWatched` / `tenantUnwatched` add or remove a connection in a map by label. Their frames go
  into a buffer per tenant and leave in the same `framesFlushed`, each batch tagged with `tenant`, so there is still
  at most one store update per animation frame.
- **Markers:** the `demo_marker` events come from `GET /v1/events?type=demo_marker` (raw events, at most 24 h),
  per tenant (tools/demo writes one to every demo tenant), polled every 15 s. The range moves each minute, so the
  cache key changes once a minute. They are drawn as violet dashed lines on the Overview (both strips; labels on the
  main chart) and on each usage chart. A label goes right of its line, else left when there is room, else no label,
  so close phases never overprint (`markerLayout`). The timeline `make demo` prints is not read: the markers carry
  the same phase changes.
- **Usage chart:** SVG stacked bars (120 bars once a second is little work, and each bar is a hover target):
  accepted, rate limited (429), rejected payload. The three colours pass the dataviz palette validator (light mode).
  The readouts above the chart are the legend. A run of `null` seconds is one hatched band labelled
  "usage unavailable", never a bar of 0. Totals for today come from `GET /v1/usage`, polled every 30 s.
- **Video mode** is a view of its own, `#/video` (no tab): throughput, alerts and up to two tenants' usage on one
  1920x1080 screen (checked: exactly 1,080 px tall), root type at 18 px, no tabs, sign-out, debug or mock controls.
  Esc or "Leave video mode" goes back to `#/demo`.
- **Mock mode:** each key maps to a demo tenant (`mock-noisy` -> demo-noisy; any key with "noisy" in it in the
  browser). The ticket names the tenant (`rt1.mock.<tenant>`), and the mock gateway scopes usage by it.
  `src/mocks/demoScript.ts` scripts demo-noisy on a 4-minute loop that starts 45 s before the page loaded:
  - steady at about 40/s;
  - at 1:00, about 1,000/s, 50 accepted and the rest 429;
  - at 3:00, steady again, with 3 s of `null` at 3:20.

  The gateway, `/v1/usage` and the `demo_marker` events all read that one script.
- **Mock usage is complete seconds only**, like the gateway: the current second was partial, so the readout showed
  about a third of the real rate. The `drop` test in `connection.spec.ts` waits 2.5 s now (one usage update a second).
- **A refetch loop:** a component that queries without a key gets a 401, which resets the API cache, so the query
  starts again. The views never mount without a key, but `useMarkers` also skips without one.
- Bundle: main chunk 158 KB gzip (153 KB at step 5).

---

## Step 7: Performance measurement (S9-F9)

**Requirement:**
- about 55 frames per second or more on a mid-range laptop during a 100× spike;
- long tasks rare and recorded;
- JS heap without a growth trend over 1 h;
- data age consistent with the 5 s SLO.

### 7.1 Build

- `src/features/perf/`:
  - frame rate from rAF deltas (p50, p5 and frames over 20 ms per second);
  - a `PerformanceObserver('longtask')` count and total duration;
  - `performance.memory` where Chromium has it (and `measureUserAgentSpecificMemory` when cross-origin isolated, if
    cheap);
  - React commits per second from `<Profiler>`;
  - Redux cost: dispatches per second by type, and reducer plus notify time per `framesFlushed` (a timing
    middleware placed first in the chain, present only in perf builds);
  - update-to-paint latency, from a frame's receive time to the commit that drew it.
- The figures go to a toggleable overlay (`?perf=1`) and to `window.__ep_perf` as JSON for Playwright to read.
- `e2e/perf.spec.ts` (Playwright, Chromium):
  - CPU throttling through CDP (`Emulation.setCPUThrottlingRate` 4, then 6);
  - open the Overview on the synthetic tenants fed by `make agg-flood` (server plan 9.7);
  - run 60 s steady, then 60 s at `--spike-x 100`;
  - collect `__ep_perf` every second and fail the test if the budget fails.
- `e2e/soak.spec.ts`:
  - 1 h at a steady high rate;
  - a heap sample every 30 s (with `HeapProfiler.collectGarbage` first);
  - a linear-fit slope test: fail on growth above a threshold set from the first runs;
  - long tasks and frame rate over the hour.
- A `perf` mode for the U-experiments:
  - `?render=per-message` dispatches `framesFlushed` for every frame, breaking the 10 Hz rule on purpose (U8, U1's
    "without throttling" browser half);
  - `?cap=0` turns off `pushCapped` trimming, so the arrays are unbounded (U7's "before").

  Both are dev-only and shown loudly on screen.
- `docs/perf-budget.md` browser half: method, machine, throttling, input rates, and tables with empty "Measured"
  cells.

### 7.2 Tests (light)

- Perf counters are unit-tested with a fake rAF and a fake `PerformanceObserver`.
- `e2e/perf.spec.ts` and `soak.spec.ts` are typechecked and lint-clean.
- Optionally, a 20 s perf spec against the **mock** in headless Chromium, using the cached `chromium-1223`.

  This one is light enough to run here if the machine allows. It is optional, because Chromium plus Vite takes about
  1 GB.

### 7.3 Done when

Light:
- [x] Overlay shows all five figures in mock mode.
- [x] The specs compile.
- [x] `perf-budget.md` browser half has its method written.

Deferred:
- [ ] D-7.1: the spike run at 4× and 6× CPU throttling.
- [ ] D-7.2: the 1 h soak.
- [ ] D-7.3: U1/U7/U8's "before" runs with the dev modes, for the before-and-after charts (PRD §10 artifact 3).

### 7.4 Implementation notes

- **One monitor, injected clocks.** `src/features/perf/perfMonitor.ts` is a plain class: rAF, the clocks, the
  `PerformanceObserver`, the heap readers and the data-age reader are passed in, so 18 unit tests drive it with a fake
  rAF, a fake observer and a fake clock. Every figure covers a rolling 10 s window; long tasks are also counted since
  start. `window.__ep_perf` is a getter: each read is a fresh snapshot, plain JSON.
- **Frame rate p5 is the rate at the deltas' p95** (a slow frame is a long delta). Frames over 20 ms are counted per
  second. A tab that was hidden restarts the frame clock on `visibilitychange`, so the hidden time is not a slow frame.
- **Redux cost:** a timing middleware first in the chain times `next(action)`, which is the reducers plus the store's
  subscribers (react-redux's notify); `framesFlushed` also hands over its frames' receive time.
- **Update to paint:** from the newest frame in a flush to the first animation frame after the next React commit. It
  is a lower bound (older frames in the same flush waited longer); the gateway's conflation is not in it.
- **Builds:** the tooling loads only in development, mock mode and a new **perf build** (`vite build --mode perf`,
  `make dashboard-perf-preview`), and only when the URL asks. The perf build aliases `react-dom/client` to
  `react-dom/profiling`, so `<Profiler>` reports in an optimised bundle (+6 KB gzip on the main chunk). The production
  bundle has none of it: checked by grepping `dist` (the build check had to be written out in `main.tsx`; an imported
  `PERF_BUILD` constant was not folded, and the two perf chunks shipped).
- **Experiment modes:** `?render=per-message` makes the middleware flush on every data frame (a unit test: 50 frames, 50
  flushes); `?cap=0` sets the series cap to Infinity (`setSeriesCap`). A red banner says so on every view. In the
  browser on the mock: 7.5 flushes a second instead of 1.1.
- **The budget is code** (`budget.ts`, unit-tested): `judgeRun` for a phase's once-a-second snapshots (frame rate p50
  >= 55, long tasks <= 2 a minute and none over 250 ms, data age p95 <= 5 s) and `judgeHeap` (least-squares slope after
  a 5-minute warm-up, <= 5 MB/h as a first guess). The specs write every sample and the verdict to
  `test-results/perf/*.json`; an experiment-mode run is recorded and not judged.
- **The specs start the input themselves:** `perf.spec.ts` starts `make agg-flood` once the page is live, so the steady
  and spike phases line up with the samples (`PERF_FLOOD=0` when it already runs). The key is `KEY_SYNTHETIC_0` from
  `.run/demo/keys.env`, read by the spec and put in sessionStorage, never printed or written to the results.
  `PERF_TARGET=mock` runs them against the mock gateway's flood (no backend).
- **What the browser pane showed (mock mode):** every figure fills in. Its frame rate means nothing: the desktop app's
  pane throttles animation frames while it is not being used (an independent rAF loop got 16 frames in 3 s, the same as
  the counter). That also made update-to-paint about 150 ms there. The real numbers need Playwright's Chromium: D-7.1.
- Not run here (the laptop): the optional 20 s mock perf spec in headless Chromium. `playwright test --list` finds the
  three runs (two CPU rates and the soak).

---

## Step 8: Close-out

### 8.1 Build

- Playwright e2e specs, in `apps/dashboard/e2e/`, run through the edge:
  - **live:** the Overview reaches `live` and the `__total__` line moves within 10 s of `make demo SCENARIO=steady`;
  - **gateway kill:** kill both gateways; the UI shows `offline` within 2 heartbeats, then `live` again after they
    start, with no reload and no page error;
  - **stalled:** stop the processor; the UI shows `stalled`, with no flat line drawn past the last point;
  - **consistency:** after quiet time, Overview equals the Query API for the same windows;
  - **no access:** a revoked key gives "no access" and no retry loop;
  - **SSE:** the live spec passes again with `?transport=sse`.
- Tag the tests with guarantee ids `[G40.*]` and draft the guarantees in
  `docs/plans/stage-9-guarantees-draft.md` next to G34-G39:
  - **G40:** the dashboard never shows stale or offline data as live;
  - **G41:** the browser receives at most `rate_hz` frames per subscription and commits at most 10 times per second,
    whatever the input;
  - **G42:** client memory is bounded by configuration, not by run time.

  They are promoted only from passing runs.
- `make dashboard-e2e` and `make dashboard-perf` write stamped JSON reports like the other suites, so
  `make guarantees` can check them.
- Docs:
  - `docs/dashboard.md` final;
  - `docs/README.md` link;
  - runbook entry "the dashboard says X";
  - the server plan's Appendix A "Browser half" column ticked.
- Tag checklist for `stage-9-complete`: the server plan's D9 to D11 runs, this plan's Appendix C, PRD exit criteria
  §12 (except U1-U12, which are recorded separately), and the video.

### 8.2 Done when

Light:
- [x] `make dashboard-test`, typecheck, lint and `vite build` pass.
- [x] Every e2e spec compiles.
- [x] Guarantees drafted.

Deferred:
- [ ] D-8.1: run `make dashboard-e2e` against the full stack.
- [ ] D-8.2: promote G40-G42 after the runs pass.
- [ ] D-8.3: tag.

### 8.3 Implementation notes

- **Four spec files, six tests, a fresh tenant each** (`e2e/stack.ts`: a tenant and key through admin-api, events
  through the edge, `GET /v1/aggregates`). Nothing else writes to the tenant, so the consistency spec compares exact
  counts, and the live spec sends its own traffic instead of needing `make demo` running.
  - `live.spec.ts`: WebSocket and `?transport=sse`; the total strip's newest value grows within 10 s.
  - `resilience.spec.ts`: "kill both gateways" is a **SIGSTOP** of every gateway make up started (a dead peer: no
    close, no frames), which is what "offline within 2 heartbeats" is about; a real kill closes the socket and shows
    "Reconnecting" instead, which the unit tests cover. SIGCONT brings "Live" back: no reload (a window marker
    survives), no page error. The processor is frozen the same way; for 70 s (a minute boundary at least) the newest
    drawn point must not move.
  - `consistency.spec.ts`: 7, 13 and 21 events of three types in the previous minute; the "Last minute" cells and
    `GET /v1/aggregates` must both say exactly that.
  - `access.spec.ts`: revoking the key closes the stream (4010); the reconnect's ticket is refused, so the dashboard
    returns to the key screen ("That key was refused"); at most two ticket requests in the next 20 s; the key is gone
    from the tab.
- **What the specs read from a canvas:** each chart's host carries its newest point (`chartProbe`: `data-last-x`,
  `data-last-y`, `data-gap`), and the "Last minute" cells carry the exact window and count (`data-ws`, `data-v`; the
  text is abbreviated). A few attributes, no test-only code path.
- **Two Playwright projects**, `e2e` and `perf`, so `make dashboard-e2e` never starts the hour-long soak.
- **Stamped reports:** `make dashboard-test` (`dashboard-unit`), `dashboard-e2e`, `dashboard-perf`, `dashboard-soak`.
  `tools/guarantee-check` now reads Playwright's JSON reporter too (`normalizeReport`: nested titles, files from the
  report's `rootDir`, only "expected" passes, flaky never proves a claim, a run error fails the report; checked against
  a real report written by `playwright test --list`), and its source hash covers `apps/` (every existing report was
  already stale from the Stage 9 server work, so this costs no extra reruns). The Playwright call runs in a subshell,
  so the stamp step runs from the repo root (`make -n` caught it).
- **Guarantees G40-G42** are drafted in `stage-9-guarantees-draft.md` with their 21 test ids: 13 unit tests tagged in
  place (uiState, the middleware, the slices, the table throttle) and the e2e, spike and soak runs. The spike run also
  checks at most 10 store flushes a second now (`flushesPerSMax` in `budget.ts`, G41).
- **Docs:** `docs/dashboard.md` is final (status, the Tests section, the e2e hooks); `docs/runbooks/dashboard.md`
  ("the dashboard says X": every banner and indicator, what it means, where to look), linked from `docs/README.md`;
  the server plan's Appendix A browser column ticked; the tag checklist is in `stage-9-deferred-runs.md`.
- Run here: `make dashboard-test` (stamped `dashboard-unit`), typecheck, lint, the production build, the checker's
  tests, `playwright test --list`. Not run here: `make dashboard-e2e`, `dashboard-perf`, `dashboard-soak` (D-8.1,
  D-7.1, D-7.2).

---

## Appendix A: Requirement coverage (browser half)

| Requirement | Step | Browser deliverables |
| --- | --- | --- |
| S9-F1 | 1 | WS and SSE transports over one connection layer; snapshot-then-update applied in order |
| S9-F2 | 2 | (server-owned) the middleware's own conflation of pending frames and the 10 Hz `framesFlushed` cap |
| S9-F3 | 1 | honour `4009 slow` and the backoff floor |
| S9-F4 | 1 | `SeqTracker` gap detection, resume fields, `resync` / `resumed` handling, `resync_limited` retry |
| S9-F5 | 1 | key gate, ticket fetch, `closeAction` for every code, "no access" state |
| S9-F6 | 0, 1 | single origin (edge or Vite proxy), `goaway` and `1012` handling with jitter |
| S9-F7 | 4, 5 | Overview, Alerts, Explore; RTK Query endpoints for every HTTP call (status, alert history, rules, types, aggregates, top types, usage) |
| S9-F8 | 3 | data age, connection badge, the §9.2 states, no flat line |
| S9-F9 | 2, 7 | batched `framesFlushed` (≤ 10/s), capped series, memoized selectors, hidden-tab pause; frame rate, long tasks, heap measured |
| S9-F10 | 6 | usage panel, tenant switcher, phase markers, video mode |

## Appendix B: Browser knobs for the experiments (U1-U12, not planned here)

| Experiment | Browser knob / metric |
| --- | --- |
| U1 Spike flood | `?perf=1`, `?render=per-message`, with the server's `GW_RATE_HZ=0` |
| U2 Slow clients | Chromium CPU throttling 6×, the mock `slow` fault, `4009` handling |
| U3 Reconnect storm | backoff histogram test, reconnect counter in `__ep_perf` |
| U4 Gaps and resync | mock `drop`, resync counter, the "resyncing" series state |
| U5 Connection scale | (server-side) |
| U6 Fan-out cost | (server-side) |
| U7 Browser memory | `?cap=0`, soak heap samples, hidden-tab CPU |
| U8 Rendering | `?render=per-message`, `?chart=svg`, React commit counter, Redux dispatch and reducer timings |
| U9 Authorization | key never in URL or logs; "no access" state |
| U10 SSE vs WS | `?transport=sse` |
| U11 Degradation | the §9.2 states, D-3.1, D-3.2 |
| U12 Chaos | video mode during `make demo SCENARIO=chaos` |

## Appendix C: Deferred runs (needs the stack, a real browser under load, or hours)

These join [stage-9-deferred-runs.md](stage-9-deferred-runs.md) when each step is built. Every row is written the
same way: command, what passing looks like, which doc to update.

| Id | Step | Run | Pass |
| --- | --- | --- | --- |
| D-0.1 | 0 | `curl -i :8080/` with the edge up | 200, the dashboard's `index.html` |
| D-1.1 | 1 | dashboard through the edge, WS then `?transport=sse` | `live` on both |
| D-1.2 | 1 | `docker restart` one gateway under the dashboard | reconnects within the backoff window (snapshot "other instance": a restart is a new boot) |
| D-3.1 | 3 | stop the processor, then start it | `stalled`, then `live`; no flat line |
| D-3.2 | 3 | stop both gateways, then start them | `offline` within 2 heartbeats, recovers without reload |
| D-4.1 | 4 | ADR 0038 comparison at 4× and 6× CPU throttling | numbers in the ADR |
| D-4.2 | 4 | `make demo SCENARIO=steady` | three tenants on the Overview |
| D-5.1 | 5 | `make demo SCENARIO=spike` | `orders spike` fires, then resolves |
| D-5.2 | 5 | consistency after quiet time | Overview = Query API |
| D-6.1 | 6 | `make demo SCENARIO=full` in video mode | all five scenes show (= server D10.5) |
| D-7.1 | 7 | `make dashboard-perf` with `agg-flood --spike-x 100`, 4× and 6× | ≥ 55 fps p50, long tasks recorded, budget met |
| D-7.2 | 7 | 1 h soak | heap slope under threshold, fps stable |
| D-7.3 | 7 | U1/U7/U8 "before" runs | before-and-after charts in `perf-budget.md` |
| D-8.1 | 8 | `make dashboard-e2e` | all specs green, stamped report |
| D-8.2 | 8 | promote G40-G42 | `make guarantees` green |
| D-8.3 | 8 | tag `stage-9-complete` | all checklists done |
