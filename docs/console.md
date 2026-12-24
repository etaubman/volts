# Operations Console user guide

The **Volts Operations Console** (`apps/console`) is a Vite SPA that connects to a running broker through the dev proxy or production ingress. It uses `@volts/client` for live WebSocket state and admin HTTP for SQL, policy, queues, and gate evidence.

## Run locally

Use Rustup and Node.js 24 with npm. Run each block of commands from the repository root in its own terminal. The console imports the TypeScript client from this checkout.

```bash
# Terminal 1 — broker
cargo run --locked -p volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100

# Terminal 2 — synthetic load (optional)
cargo run --locked -p volts-sim -- stream --url ws://127.0.0.1:9000/v1/ws --rate 2000 --events 50000

# Terminal 3 — console
(cd clients/typescript && npm ci && npm run build)
(cd apps/console && npm ci && npm run dev)
```

Open `http://127.0.0.1:8080`. The UI proxies API calls per `vite.config.ts`. To watch a complete order, select **orders** in the topic picker, open **Live Stream** and run `./examples/javascript/run.sh` from the repository root. A broker started with `--demo` initially selects the seeded `td.orders` topic. The simulator and language examples publish to `orders`.

## Navigation

Sidebar sections map to view panels in `index.html`:

| Panel | Purpose |
|---|---|
| **Overview** | KPI strip, cluster health, connection status |
| **Live Stream** | Rolling message tape, live pause/resume, filter expression |
| **Metrics & Telemetry** | JSON metrics viewer with text filter |
| **Topics & SOW** | Topic picker, SOW grid, row inspector |
| **Views & Joins** | Grouped views, joined rows, lineage |
| **SQL Studio** | Read-only SQL, explain plan, history, cancel |
| **Queues & DLQ** | Queue monitor via admin API |
| **Demo & Load** | Seeded demo controls |
| **Auth & Policy** | Policy revision / audit snapshot |
| **Diagnostics** | Broker diagnostics bundle |
| **Parity & Gate Evidence** | Native gate / parity status |

## Keyboard shortcuts

| Shortcut | Action |
|---|---|
| **⌘K** / **Ctrl+K** | Open command palette |
| **Escape** | Close command palette |

Command palette actions (see `apps/console/src/app.ts`):

- Go to Overview, Live Stream, SOW Explorer, SQL Studio, Queues / DLQ
- Reconnect broker
- Toggle light/dark theme

## Live stream controls

- **Pause / Resume (live)** — freezes the live display while the client continues to process snapshots and changes. Resume shows the latest state.
- **Tape pause / resume** — freezes the visible tape independently. New frames continue to enter the bounded buffer.
- **Inspector pause** — freezes detailed message JSON in the inspector drawer.
- **Filter expression** — client-side tape filter (does not change server subscription filter).
- **Hide PROGRESS** — toggles PROGRESS rows in the tape.
- Click a tape row to open the **inspector** with raw wire JSON.

## SOW explorer

- Choose **topic** (`orders`, `trades`, etc.).
- Grid shows current keyed rows from the in-browser `SnapshotEpoch` + worker-backed store.
- Selecting a row highlights the latest inspector payload.

## Views & joins

Displays grouped view metadata and joined rows fetched from `GET /admin/v1/views?topic=…`, with lineage text for debugging incremental joins.

## SQL Studio

- Enter read-only SQL in the editor.
- **Run** → `POST /admin/v1/sql`
- **Explain** — shows plan JSON in the plan pane
- **Cancel** — aborts in-flight fetch via `AbortController`
- Results render in a sortable table; timing shown in the footer.

## Theming & layout

- **Theme toggle** — switches `theme-light` / `theme-dark` on `body`.
- **Sidebar collapse** — hides navigation for small screens.
- **Inspector close** — collapses the right-hand inspector column.

## Configuration

| Env var | Effect |
|---|---|
| `VITE_BROKER_WS` | Override WebSocket URL |
| `VITE_BROKER_ADMIN` | Admin API base (default proxied) |
| `VITE_BROKER_METRICS` | Metrics path |

## Build for production

```bash
cd clients/typescript && npm run build
cd apps/console && npm run typecheck && npm run test && npm run build
```

Serve `apps/console/dist` via `BrokerConfig.static_ui_dir` or any static host with matching API routes.
