# Dashboard (Stage 9)

The React dashboard in `apps/dashboard`: Overview, Alerts, Explore and a Demo panel over the realtime gateway and the
Query API. Plan: [stage-9-dashboard-plan.md](plans/stage-9-dashboard-plan.md). Wire protocol:
[realtime-protocol.md](realtime-protocol.md).

Status: **built** (plan steps 0-8). Every view, the demo panel, video mode and the performance tooling are in place
and tested without a backend. The runs that need the whole stack, a real browser under load or an hour are listed in
[stage-9-deferred-runs.md](plans/stage-9-deferred-runs.md) (D-0.1 to D-8.3); its guarantees G40-G42 are drafted in
[stage-9-guarantees-draft.md](plans/stage-9-guarantees-draft.md). When it says something unexpected:
[runbooks/dashboard.md](runbooks/dashboard.md).

## Stack

| Concern | Choice |
| --- | --- |
| Build | Vite 8, React 19, TypeScript (strict) |
| Client state | Redux Toolkit: `configureStore`, slices injected per feature (`combineSlices().inject`), typed hooks (`useAppSelector`, `useAppDispatch`), listener middleware for cross-slice reactions |
| Server state | RTK Query: one `api` slice (`src/services/api.ts`), endpoints injected per feature, one `ApiError` shape |
| Realtime | WebSocket (SSE optional) owned by a Redux middleware (step 2); frames are batched, at most 10 dispatches per second |
| Styling | Tailwind CSS v4 (`@tailwindcss/vite`): tokens in `src/styles.css` (`@theme`), utility classes in components, shared `Button` / `Input` in `src/components/ui.tsx`; the design system below |
| Fonts | Bricolage Grotesque (display) and IBM Plex Sans (interface), self-hosted variable fonts (`@fontsource-variable/*`), no CDN |
| Charts | uPlot (canvas), decided in ADR 0038 (step 4) |
| Tests | Vitest + React Testing Library in jsdom, MSW for HTTP; Playwright (pinned 1.60.0) for e2e and performance |

## Design system: "strip chart"

The pipeline is read the way a chart recorder is read: pale graph paper, a pen trace, red ink for alarms. That is
where the identity comes from; the rest stays quiet.

| Token | Hex | Use |
| --- | --- | --- |
| `paper` | `#EEF3F0` | the page: cool green-grey graph paper (not cream) |
| `sheet` | `#FBFDFC` | raised surfaces: the header, a panel, a field |
| `grid` / `grid-strong` | `#D3DFDA` / `#B6C8C1` | graph lines and borders |
| `ink` | `#14262B` | text |
| `graphite` | `#5E7277` | secondary text |
| `pen` (+ `pen-deep`, `pen-soft`) | `#2148C9` | the live trace, the one primary action per screen, the selected tab, focus |
| `alarm` (+ `alarm-soft`) | `#C8372D` | alerts, errors, thresholds crossed |
| `live` / `stale` / `offline` | `#1E8E5E` / `#B7791F` / `#8A9A9E` | data states (step 3) |

Rules:

- **The trace is the one bold element.** It is the key screen's hero (the pen draws across the paper once, left to
  right, the only motion that is not a response to the user) and the logo mark. A view shows a trace only with real
  data: an illustrative series is brand art, never presented as data.
- **Type:**
  - Bricolage Grotesque (slightly condensed, tight tracking) for the wordmark, view titles and, later, big numbers.
  - IBM Plex Sans for everything else.
  - Tabular figures everywhere, so numbers line up in columns.
  - Sentence case. No all-caps labels and no monospace labels.
- **Flat paper:**
  - No shadows and no gradients.
  - Hierarchy comes from paper vs sheet, a grid-strong border, and the graph texture (`bg-graph`) where data will be
    drawn.
  - Radii: 10 px for sheets, 8 px for fields and buttons, round only for status dots.
- **Colour has a meaning:**
  - Blue is the pen: data, the action, focus.
  - Red is an alarm and is never decoration.
  - Green, amber and grey are reserved for the data states.
- **Motion answers the user:**
  - The tab underline slides to the selected view.
  - Fields show a soft pen-blue ring when focused.
  - Nothing else moves, and `prefers-reduced-motion` turns motion off.
- **Accessibility floor:**
  - Visible keyboard focus everywhere. The tab focus ring is inset because the tab row scrolls.
  - Labels are tied to their fields.
  - Decorative SVGs are `aria-hidden`.
  - The layout works down to 375 px: on phones the tabs get their own row.
- **Copy** names what the user sees and does ("Open dashboard", "Not connected"), never how the system is built.

## Running it

| Mode | Command | Backend | Open |
| --- | --- | --- | --- |
| Mock | `make dashboard-mock` | none: MSW answers the HTTP API, a mock gateway in the page answers the realtime connection | http://localhost:5173 (any key) |
| Development | `make dashboard-dev` | `make up` (includes the edge :8080) | http://localhost:5173 |
| Development, no edge | `VITE_GATEWAY=http://localhost:8120 VITE_QUERY=http://localhost:8050 make dashboard-dev` | `make up` | http://localhost:5173 |
| Through the edge | `make dashboard-preview` (production build on `:4173`) | `make up` | http://localhost:8080 |
| Tests | `make dashboard-test` | none | |
| End to end | `make dashboard-e2e` | `make up` (`AUTH_SOURCE=postgres`), the edge, `make dashboard-preview` | (Playwright) |
| Performance | `make dashboard-perf-preview`, then `make dashboard-perf` / `make dashboard-soak` | as above, plus `make demo-seed` | (Playwright) |

The browser always talks to one origin. In development the Vite server proxies `/v1/realtime/ticket` and `/v1/*` to
query-api and `/v1/realtime/*` (WebSocket and SSE) to the gateways, the same routes as the edge
(`deploy/envoy/envoy.yaml`). Through the edge, `GET /` and `GET /assets/*` go to the dashboard; every other unknown
path is still a 404.

## The realtime connection

`src/realtime/` is the connection core, plain TypeScript with no React or Redux. The **realtime middleware**
(`src/features/realtime/realtimeMiddleware.ts`) owns it:

- the shell dispatches `realtime/start` once there is a key; signing out or a rejected key stops it;
- views never open a connection: they call `useRealtimeSubscription(spec)` (ref-counted by id);
- data frames go into a buffer (latest row per key) and reach the store as **one `realtime/framesFlushed` per
  animation frame, at most 10 per second**; status and idle frames dispatch at once; `clock/ticked` runs twice a
  second;
- a hidden tab gets no flushes and no ticks (the socket stays, the buffer conflates); showing it flushes once;
- the store keeps `connection`, `status`, `series` (at most 600 points per series), `alerts` and `usage`.

### Overview

`#/overview` shows events per minute for the last hour: "All types" as its own strip, the 8 busiest types and "Other
types" below, the busiest-types table (last complete minute, a 30-minute sparkline, share of all events) and a
freshness panel. The current minute is dashed until it is complete. Colours follow the type, never its rank.

Charts are uPlot on canvas ([ADR 0038](adr/0038-dashboard-chart-library.md)); `?chart=svg` draws the same chart with
Recharts, for comparison (experiment U8). `?mock=flood` (mock mode) gives the load the ADR measured.

### Alerts

`#/alerts` has two parts:
- **Now:** alerts firing or pending, and those resolved recently, from the live `alerts` channel. Firing alerts come
  first. Each row shows the value against the threshold and links to Explore at the alert's window.
- **History:** every change of the last 7 days from `GET /v1/alerts/history`, newest first, with a rule filter.
  - "Show older" loads the next 100. The list never holds more than 200; once the newest page leaves, "Back to
    newest" returns to it.
  - The history refetches by itself 5 s after an alert resolves (no polling).

A firing alert also shows in a banner on every view.

### Explore

`#/explore` shows any past range from the query API's stored aggregates:
- **Range:** a preset (15 min to 7 days) or a custom from/to in your time zone.
- **Types:** up to 8 chosen, or the busiest 8 of the range.
- **Metric:** count, sum, average, smallest, largest.
- **Window:** automatic, or chosen yourself.

The view lives in the URL, so a link opens the same view:
`#/explore?range=1h&types=a,b&metric=avg&window=1h`, or `from` / `to` in place of `range`.

The automatic window is the finest that fits the chart (1 minute up to 2 days, else 1 hour). If the API answers
`too_many_points`, Explore uses the window the API suggests and notes it above the chart.

### Demo

`#/demo` shows each tenant's ingest per second for the last 120 s, from the `usage` channel: accepted, rate limited
(429) and rejected payload, as stacked bars. Below each chart are today's totals (`GET /v1/usage`).
- A second the gateway could not read is a hatched gap labelled "usage unavailable", never a 0.
- Violet dashed lines mark a demo scenario's phase changes (the `demo_marker` events `make demo` writes), here and on
  the Overview chart.

**Watch another tenant** adds a tenant next to yours, for the noisy-neighbour scene. You give a name and that tenant's
API key; it gets its own connection. The key stays in this tab (sessionStorage), is never shown again, and is
forgotten when you sign out.

**Video mode** (`#/video`) is one 1920x1080 screen for recording: throughput, alerts and usage in larger type, with no
tabs or controls. Esc leaves it.

In mock mode, any key with "noisy" in it is demo-noisy. Its scripted scene starts 15 s after the page loads and loops
every 4 minutes.

### Data age and connection status

Every value says how old it is, and why when that is not "live". The state comes from the protocol's `uiState` rule
(protocol §9.2), as `makeSelectUiState()` over the store:

| State | Shows |
| --- | --- |
| live | the age in ink; the badge says Live |
| lagging | banner "Catching up."; values as usual |
| unknown | banner "Pipeline status unknown." |
| no new data | "No new events since 12:03:10" on the value; no banner (a quiet tenant is not a failure) |
| stale | the age in amber; the chart greyed with "Stale, 14 s old" |
| stalled | banner "Pipeline stalled since 12:03:10."; charts greyed, labelled gap |
| offline | "not connected" with the age; banner "Connection lost. Reconnecting in 3 s." |

Charts never draw past their newest real point: `liveExtent()` (`src/components/charts/`) ends the line there and
shades the time since, labelled when the pipeline stalled or the connection is gone.

To see each state without a backend, use the mock faults on `#/debug` (or `?mock=stall`, `lag`, `unknown`,
`idle`, `late`, `silent`, `flood`).

- **Every attempt gets a new single-use ticket** (`issueTicket`, an RTK Query mutation with `track: false`, so no
  ticket is kept in state).
- **WebSocket** by default. With `?transport=sse`, **Server-Sent Events** instead:
  - the subscriptions go in `subs=`, and a change of the list opens a new stream;
  - the browser's own retry (session cookie, `Last-Event-ID`) is left alone;
  - when the browser gives up, a new ticket and `last_event_id=` resume the stream.
- **Every close goes through `closeAction`**, the protocol package's one table:
  - `4003` stops;
  - any other code reconnects with a new ticket, after full-jitter backoff (base 500 ms, cap 30 s);
  - the attempt counter resets only after 30 s of being connected.
  - A revoked key (`4010`) is not a special case: the next ticket request answers `401` and the connection stops as
    "key not accepted".
- **Floors** on top of the backoff:
  - `slow` (`4009`): 5 s;
  - policy, too-big and protocol errors: 10 s;
  - a `429` on the ticket: `Retry-After`;
  - `goaway`: `reconnect_after_ms`, counted from the goaway frame.
- **Resume:**
  - after a reconnect, each `subscribe` carries the previous `hello`'s session and boot and the last seq applied;
  - `SeqTracker` drops duplicates and holds frames back after a gap;
  - a gap sends one `resync`, repeated after `resync_limited`.
- **Offline:** no frame for 2 × `heartbeat_ms`. Browsers cannot see WebSocket pings or SSE comments, so the client
  pings at half the heartbeat and the gateway's 5 s `status` keeps a quiet connection talking.
- **Clock offset:** `ClockOffset` reads every `ts` / `server_time`, for data age (step 3).

### `#/debug` and the mock gateway

`#/debug` has no tab. It shows the connection's state and the last 150 frames that reached the app (newest first;
click a row for its JSON). In mock mode (`make dashboard-mock`) the gateway is `src/realtime/mock.ts`, running in the
page:

- **Traffic:** five event types, two alerts that change over time, and usage per second.
- **Rules it keeps:** the gateway's own (the protocol parser, seq per subscription, resume within a boot for 30 s,
  `resync_limited`, `idle`, `status`).
- **Faults** (buttons on `#/debug`; `?mock=stall,flood` turns toggles on at load):

| Fault | What happens |
| --- | --- |
| Stall the pipeline | status says `stalled`, data stops |
| Stop the traffic | data stops, the pipeline stays live, subscriptions get `idle` |
| Flood | ten times the traffic; frames stay at `rate_hz`, usage shows rate-limited events |
| Lose one update | each subscription skips a seq: gap, resync, snapshot "because client" |
| Restart the gateway | `goaway`, close `1012`, a new boot: snapshots "because other instance" |
| Close as too slow | close `4009`: a 5 s floor, then a resume of the same session (no snapshot) |

The mock gateway is loaded only in mock mode; a production build does not contain it.

### Performance: `?perf=1` and the experiment modes

`?perf=1` (in development, mock mode and a perf build) shows the browser's counters in a corner and publishes them as
`window.__ep_perf`, for the Playwright specs. Every figure covers the last 10 s:

| Figure | From |
| --- | --- |
| Frame rate | the time between animation frames: p50 and p5 (from the time's p50 and p95), frames over 20 ms per second |
| Long tasks | `PerformanceObserver('longtask')`: count and time in the window, and since the page loaded (Chromium) |
| JS heap | `performance.memory` (Chromium); `measureUserAgentSpecificMemory` every 30 s when the page is cross-origin isolated |
| React commits | a `<Profiler>` at the root: commits per second, their p50 and p95 |
| Dispatches, flush cost | a timing middleware first in the chain: actions per second by type, and the reducers plus subscribers per `framesFlushed` |
| Update to paint | from the newest frame in a flush to the first animation frame after the commit that drew it |
| Data age | what the Overview's "All types" badge says |

Two experiment modes break a rule on purpose, for the "before" half of experiments U1, U7 and U8. A red banner says so
on every view:
- `?render=per-message`: one store update per data frame, not at most 10 a second.
- `?cap=0`: series are never trimmed, so memory grows without bound.

A production build has none of this (the code is not in the bundle). `make dashboard-perf-preview` serves a **perf
build** instead (`vite build --mode perf`: optimised, with React's profiling build so `<Profiler>` reports). The specs
in `e2e/` run against it; see [perf-budget.md](perf-budget.md#browser-dashboard-plan).

The browser pane in the desktop app throttles animation frames while you are not using it (about 16 frames in 3 s),
so its frame rate means nothing; measure in Playwright's Chromium.

## The API key

The dashboard asks for a tenant API key once. To get one locally: `make demo-seed`, then take a key from
`.run/demo/keys.env` (gitignored; never paste a key into a chat, a ticket or a commit).

- The key stays in the tab: memory and `sessionStorage`. It is never written to `localStorage`, a URL, the Redux
  state or the logs, and Redux DevTools blanks any `ticket` / `authorization` / `key` field.
- It is sent only as `Authorization: Bearer` to the same origin. The realtime connection uses a short-lived,
  single-use ticket (protocol §3.1), never the key.
- A `401` from the API (wrong or revoked key) clears it and returns to the key gate with the reason. "Sign out" does
  the same.

## Layout

```
src/app/        store (setupStore), typed hooks, listener middleware, DevTools sanitizers, App shell
src/services/   RTK Query api slice, credentials (the key, outside Redux)
src/realtime/   connection core (no React, no Redux): transports (ws, sse, mock gateway), backoff, state machine
src/features/   one folder per feature: slice, selectors, injected endpoints, components
src/components/ shared primitives: Button, Input, Trace (the pen trace) and LogoMark
src/mocks/      MSW handlers (shared by tests and mock mode), browser worker, node server
src/test/       setup (MSW, jest-dom), renderWithProviders
e2e/            Playwright: the end-to-end specs (project e2e) and the measurements (project perf)
mock-public/    the MSW service worker, served only in mock mode (production builds have no public dir)
```

## Tests

| Suite | Command | Report | What |
| --- | --- | --- | --- |
| Unit and component | `make dashboard-test` | `dashboard-unit` | Vitest in jsdom with MSW and the mock gateway: slices, selectors, the middleware's flush rule, the connection core, every view; no backend |
| End to end | `make dashboard-e2e` | `dashboard-e2e` | Playwright through the edge, each spec on a fresh tenant: live over WebSocket and SSE (`live.spec.ts`), gateways and processor frozen (`resilience.spec.ts`), Overview against the Query API (`consistency.spec.ts`), a revoked key (`access.spec.ts`) |
| Spike | `make dashboard-perf` | `dashboard-perf` | 60 s steady and 60 s at x100 at 4x and 6x CPU throttling, judged by `budget.ts` |
| Soak | `make dashboard-soak` | `dashboard-soak` | an hour; heap after GC every 30 s, no growth trend |

Each writes a stamped report to `docs/generated/test-reports/` (Playwright's JSON reporter, converted by
`tools/guarantee-check`), so `make guarantees` can check the claims G40-G42 once they are promoted. Test titles carry
their claim ids (`[G40.offline]`).

The e2e specs touch only what `make up` started: they freeze a gateway or the processor with SIGSTOP (by its pid in
`.run/`) and always send SIGCONT, also when a test fails. The charts are canvases, so each chart's host carries its
newest point as data attributes (`data-last-x`, `data-last-y`, `data-gap`), and the "Last minute" cells their exact
window and count (`data-ws`, `data-v`): what the specs read.

`?debug=1` turns on the only logger (`src/lib/debug.ts`).
