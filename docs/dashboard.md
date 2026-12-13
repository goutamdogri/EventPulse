# Dashboard (Stage 9)

The React dashboard in `apps/dashboard`: Overview, Alerts, Explore and a Demo panel over the realtime gateway and the
Query API. Plan: [stage-9-dashboard-plan.md](plans/stage-9-dashboard-plan.md). Wire protocol:
[realtime-protocol.md](realtime-protocol.md).

Status: **step 0** (foundations). The shell, the key gate and the Redux / RTK Query foundation are in place; the
views arrive in steps 1-6.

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
| Mock | `make dashboard-mock` | none: MSW answers the HTTP API in the page | http://localhost:5173 (any key) |
| Development | `make dashboard-dev` | `make up` (includes the edge :8080) | http://localhost:5173 |
| Development, no edge | `VITE_GATEWAY=http://localhost:8120 VITE_QUERY=http://localhost:8050 make dashboard-dev` | `make up` | http://localhost:5173 |
| Through the edge | `make dashboard-preview` (production build on `:4173`) | `make up` | http://localhost:8080 |
| Tests | `make dashboard-test` | none | |

The browser always talks to one origin. In development the Vite server proxies `/v1/realtime/ticket` and `/v1/*` to
query-api and `/v1/realtime/*` (WebSocket and SSE) to the gateways, the same routes as the edge
(`deploy/envoy/envoy.yaml`). Through the edge, `GET /` and `GET /assets/*` go to the dashboard; every other unknown
path is still a 404.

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
src/features/   one folder per feature: slice, selectors, injected endpoints, components
src/components/ shared primitives: Button, Input, Trace (the pen trace) and LogoMark
src/mocks/      MSW handlers (shared by tests and mock mode), browser worker, node server
src/test/       setup (MSW, jest-dom), renderWithProviders
mock-public/    the MSW service worker, served only in mock mode (production builds have no public dir)
```

`?debug=1` turns on the only logger (`src/lib/debug.ts`).
