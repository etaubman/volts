# Operations Console user guide

The **Volts Operations Console** (`apps/console`) is a Vite SPA that connects to a running broker through the dev proxy or production ingress. It uses `@volts/client` for live WebSocket state and admin HTTP for SQL, policy, queues, and gate evidence.

## Run locally

Use Rustup and Node.js 24 with npm. Start from the repository root in each terminal. Use a disposable development broker. The standard console connection sends neither a `HELLO` token nor an admin bearer header.

**Terminal 1** starts an empty broker on loopback.

```bash
cargo run --locked -p volts-broker -- --ws-bind 127.0.0.1:9000 --admin-bind 127.0.0.1:9100
```

**Terminal 2** builds the local TypeScript client before starting Vite.

```bash
(cd clients/typescript && npm ci && npm run build)
(cd apps/console && npm ci && npm run dev)
```

1. Open [the console](http://127.0.0.1:8080/) or the local URL printed by Vite. Select **Same-origin proxy** and **events**. A [demo broker](OPERATOR_RUNBOOK.md) initially selects `td.orders`.
2. Open **Topics & SOW** and choose **Publish test** once. This writes a real working order under a `test-` key. Select the row to inspect its current state.
3. Open **Live Stream & SOW**. Search for that key and click its `UPSERT` to see the received frame. Selecting a full order holds that version in the inspector. Choose **Follow again** to resume automatic updates.
4. For a moving example, open a third terminal and run `./examples/javascript/run.sh`. The order keeps its key as its filled quantity changes. Find the two writes on the tape and the latest value in the grid.

For a short workload on `events`, run this from the repository root.

```bash
cargo run --locked -p volts-sim -- stream --url ws://127.0.0.1:9000/v1/ws --rate 2000 --events 50000
```

## Navigation

Use the sidebar to move between these views.

| Panel | Purpose |
|---|---|
| **Overview** | KPI strip, cluster health, connection status |
| **Live Stream & SOW** | Recent events, tape pause and stream search |
| **Broker Health** | Connection, topology, latency and queue telemetry |
| **Subscribers** | Subscription queues, slow readers and drop counts |
| **Metrics & Telemetry** | JSON metrics viewer with text filter |
| **Topics & SOW** | Topic picker, SOW grid, row inspector |
| **Views & Joins** | Grouped views, joined rows, lineage |
| **Schemas** | Compare local topic manifests and download TypeScript and Rust bindings |
| **SQL Studio** | Read-only SQL, explain plan, history, cancel |
| **Queues & DLQ** | Queue monitor via admin API |
| **Demo & Load** | Metrics and **Send demo burst**, which writes 40 updates across 16 keys on the active topic |
| **Auth & Policy** | Policy revision / audit snapshot |
| **Diagnostics** | Broker diagnostics bundle |
| **Parity & Gate Evidence** | Native gate / parity status |

## Keyboard shortcuts

| Shortcut | Action |
|---|---|
| **⌘K** / **Ctrl+K** | Open command palette |
| **Escape** | Close the palette or inspector, or clear the active stream or metrics search |
| **Space** | Toggle live pause outside a text field |
| **/** | Focus the visible stream filter |
| **T** | Cycle the theme |
| **⌘Enter** / **Ctrl+Enter** | Run a query in the SQL editor |

## Live stream controls

- **Pause tape** freezes the displayed rows. Grid updates continue and the bounded buffer still receives events. **Resume tape** shows the newest retained entries.
- The top **Pause** freezes the grid and tape. The client continues applying snapshots and changes. Resume to see the latest rows. A separately paused tape stays paused until you resume it too.
- Search the retained tape by topic, key, operation or summary. Try `test-` or `/upsert/`. Enable **Show PROGRESS** to include progress frames.

The tape holds 400 entries and renders up to 120 matches. A busy feed can displace a frame while the display is paused.

### Compare an order

Select a full order in the grid or an `UPSERT` in the tape. You can focus either table body, use the arrow keys and press Enter. **Pin order** keeps the selected image after tape eviction. **Compare with latest** reads the same key in the accepted view, even during display pause. Repeat the comparison for a new reading. **Follow again** releases the pair.

The inspector shows each observation's position, subscription epoch and row version when available. A grid position describes the view when painted. A tape position describes the received update. The comparison cannot reconstruct intervening history. It distinguishes a filter exit from deletion when the removal was observed. Otherwise the reason is unavailable.

**Copy diff** copies only changed top-level fields and identifying metadata. An absent side is omitted from JSON. An explicit null remains null. One pair per tab is limited to 1 MiB of serialized images. Partial frames are ineligible. A subscription switch, disconnect or loss of access clears the pin.


## Stream the accepted topic into a shell

In **Live Stream & SOW**, choose **Snapshot only**, **Snapshot + follow** or **Resume + follow**. **Copy command** uses the connected endpoint, topic and accepted broker filter. Draft previews and local searches are excluded. Check that your shell can reach the displayed address. A loopback URL refers to the machine running the command.

Build with `cargo build --locked -p volts-cli --bin volts` and put the binary on PATH. The command opens one new application session using `VOLTS_TOKEN` if set. For example, in a POSIX shell run

```sh
volts --endpoint ws://127.0.0.1:9000/v1/ws --format jsonl watch events --stream --snapshot-only
```

Each line has `version: 1` and a `frame`. The first frame identifies the source. Apply the initial batch at `SNAPSHOT_END` or `REPLAY_END`. Positions are decimal strings. Initialization is validated before output, bounded by `--max-pages` (4096 row batches or replay events) and `--max-bytes` (16 MiB by default). The byte limit also bounds each live frame.

For resume, supply `--follow --resume processed.json`. Save a JSON object containing `version` equal to 1, the exact `source` object from the first frame and an `offset` string through which your consumer has processed the data. A successful pipe write proves no downstream processing. Mismatched sources or expired history require reconciliation.

Use `--follow --changes 10` to finish after ten live changes. Check for a final `END` with status `complete` and exit 0. A missing end or nonzero exit means incomplete output. Diagnostics go to stderr. Denial exits 3, connection or deadline failure 6, stale history 7, output failure 9 and budget exhaustion 10. The generated command sets a five-minute deadline. A blocking stdout write may delay cancellation until the reader drains or closes.

## Check an SDK recipe

In **Demo & Load**, select a language and recipe, then **Copy check**. Run the command from the checkout on Linux using Bash 5 and GNU coreutils. Paste its JSON output into the report box to see the first failure, exit code, remedy, tool timings and dependency hints. The browser reads the pasted report locally. It cannot inspect your machine directly.

For example, run `./examples/run --check --json python snapshot`. Omit `--json` for text. A successful preflight only checks local prerequisites. Cache presence does not establish offline completeness. To verify the actual interaction, run `./examples/run python snapshot` separately. That step can download packages, build and start a disposable broker.

## Export a starter

In **Demo & Load**, choose **Python** or **TypeScript** and **Publish and subscribe**. Choose **Create starter**, review the file list and download the tar archive. Extract it into a new, empty directory. Both projects include the local SDK, its version and file hashes, licenses, configuration and a test adapted from the readings example.

From a checkout with the TypeScript SDK built, preview the same files with `node scripts/starter.mjs init typescript my-reading`. Add `--write` to create a new directory. Existing paths are refused. Substitute `python` for the Python starter.

Build matching executables with `cargo build --locked -p volts-cli --bin volts -p volts-broker --bin volts-broker`. Put both binaries together on PATH. Inside the exported project use Node 24 with `npm test`, or Python 3.11+ in a fresh virtual environment with `python -m pip install -r requirements.lock` followed by `python test.py`. The test starts its own temporary broker, reads a snapshot at value 0 and checks a live update to 25. Edit `key.txt` to try a different key.

## SOW explorer

Use **Symbols** to add a case-sensitive `/symbol IN (...)` clause to the draft expression. Separate up to 256 distinct symbols with spaces or commas. Leave it blank to remove that clause. **Preview** uses a separate subscription and shows two independent observations. **Apply** replaces the working subscription. This workflow cannot provide an atomic watchlist revision or historical changes between observations.


The State of the World (SOW) grid displays up to 800 keyed rows. Use the top topic selector to change subscriptions.

- **SOW filter expression** runs on the broker. The initial expression is `/status = 'WORKING'`. Enter `/region = 'EMEA'` and choose **Preview**. Preset chips also preview. The existing grid continues receiving updates. The preview shows a count, snapshot position and up to three keys entering and leaving when the candidate completes. The two observations can have different positions and include intervening writes.
- **Apply** switches to the latest complete candidate, including changes since the sample, and retires the old subscription. Resume a paused display first. **Cancel** discards the candidate. Editing the expression also invalidates the preview. Reconnect uses the last accepted expression.
- A preview can scan the topic and uses one extra stream. It expires after 30 seconds or 8 MiB of cumulative re-encoded UTF-8 input, including updates. A refusal displays the broker code. After `NO_SPACE`, **Refresh with gap** explicitly stops the working stream before retrying. Rows stay stale until a new snapshot completes. If the retry fails, reconnect to restore the last accepted expression.
- **STALE** means the current connection has no complete live snapshot. Previously displayed rows may remain visible during reconnection. **PAUSED** freezes the display while ingestion continues.
- **Search SOW rows** narrows the local grid by key, region or desk. Clear this search when checking a broker filter.

To verify the test order independently on an otherwise empty local broker, query the HTTP projection.

```bash
curl -fsS --get http://127.0.0.1:9100/admin/v1/sow \
  --data-urlencode 'topic=events' \
  --data-urlencode "where=/status = 'WORKING'" \
  --data-urlencode 'limit=25'
```

## Views & joins

Displays grouped view metadata and joined rows fetched from `GET /admin/v1/views?topic=…`, with lineage text for debugging incremental joins.

## Schemas

Open **Schemas** on HTTPS or localhost. Paste current and proposed v1 JSON topic manifests, or start with **Load example**. **Review & generate** checks strict readers in both directions. An added optional field can pass for existing writers while older readers reject it. Review the field paths, proposed fingerprint and sample payload. Increment the version after changes.

Download `topic.ts` and `topic.rs` for the proposed manifest. The codecs use the CLI templates. They keep decimal strings exact and distinguish absent fields from null. The supported JSON profile covers string, boolean, enum, uint64, int64, decimal and timestamp-ns. Defaults, unsupported unions, unknown constraints and unsafe identifiers are refused. The limits are 64 KiB and 128 fields per manifest.

Generation is local. It leaves broker configuration and policy unchanged. For YAML, migration classification and conformance vectors use [the CLI schema workflow](developer-experience.md).

## SQL Studio

- Enter read-only SQL in the editor.
- **Run** → `POST /admin/v1/sql`
- **Explain** — shows plan JSON in the plan pane
- **Cancel** — aborts in-flight fetch via `AbortController`
- Select a result row to inspect it. Export the current results as CSV or JSON.

## Theming & layout

- **Theme toggle** — cycles through light, dark and system settings.
- **Sidebar collapse** — hides navigation for small screens.
- **Inspector close** — collapses the right-hand inspector column.

## Configuration

The endpoint selector changes the WebSocket only. If the tape and counters disagree, confirm that the socket and HTTP requests reach the same broker. Vite proxies `/v1/ws` to port 9000 and `/admin`, `/metrics`, `/stats`, `/healthz` and `/readyz` to port 9100. Set any overrides at build time.

| Env var | Effect |
|---|---|
| `VITE_BROKER_WS` | Override WebSocket URL |
| `VITE_BROKER_ADMIN` | Admin API base (default proxied) |
| `VITE_BROKER_METRICS` | Metrics path |

## Build for production

```bash
(cd clients/typescript && npm ci && npm run build)
(cd apps/console && npm ci && npm run typecheck && npm run test && npm run build)
```

Serve `apps/console/dist` via `BrokerConfig.static_ui_dir` or a static host. Configure matching HTTP routes and WebSocket upgrades at the proxy. Keep the console and operator routes on a protected network. Review [listener security](SECURITY_AND_AUTH.md) before deployment.

### Inspect the active topic

In Schemas, **Inspect active topic** opens a separate read session to the active endpoint. It requests the existing dx_read_v1 extension and reports the description's generation, observed offset, key, mode and declared schema identity. Review a proposal to compare its fingerprint with that observation. Inspect again to refresh. Changing topic or endpoint clears the observation. An unavailable extension, denied read or undeclared schema gives no compatibility verdict from the broker. Local review remains available without this read.

### Connections offline inspection

Run `volts-connect inspect route.json other.json > inspection.json` with the nested Connect CLI. Check the exit status before using the report. The compiler checks the plan together and emits only public route IDs, topics, directions, adapters, profiles and signatures. Use public IDs and topics of 1–128 ASCII letters, digits, dots, hyphens or underscores. Never select route files or include credentials in those names.

Open the console with `?connections=offline` and choose **Connections**. Load the report (up to 500 routes and 512 KiB), then use arrow keys to inspect each direction. Clear releases the report. No Connect requests are made. The plan is static and says nothing about deployment, lag or health.

### Tape retention during pause

Pause tape freezes the displayed entries while the book continues updating. If more than 400 new frames arrive, the last resume (including the global pause control) shows how many incoming frames fell outside the retained window. This count covers all tape entries before display filtering. It does not measure broker loss.

### Dashboard checks (#525)

After building the TypeScript SDK, run `npm test` in `clients/react` and `npm run coverage` in `apps/console`. The React suite exercises disposal during a snapshot and competing viewport requests. The console suite checks ring overflow and the worker bridge across three histories of 5,500 deliveries each.

For the browser cases, run `npm run build` and `npx playwright install chromium` in `apps/console`. Set `CHROMIUM_PATH` if using a different installed Chromium executable. Run the following commands from the same directory.

| Check | Command | What to look for |
|---|---|---|
| Negative control | `node qualification.mjs 4 2 60 negative` | Must fail on a false LIVE badge before snapshot completion |
| Hidden reconnect | `node qualification.mjs 15 2 60 nightly` | Requires an observed hidden → foreground transition and a complete replacement cut |
| Dashboard soak | `node qualification.mjs 1800 2 60 release` | Switch tabs every 250 ms, reload both documents and their workers every minute, verify zero workers after close |
| Refresh profile | `Q21_HEADFUL=1 node qualification.mjs 120 5 60 benchmark` | Requires a matching real display and observed cadence. Repeat for 1, 5 and 10 tabs at 60 and 120 Hz |

The harness uses an isolated local browser profile, a deterministic transport and the built console with its real worker. Only the test page expands the 320 px grid scroll area to expose all 80 selected rows from 5,000 symbols. It checks row identity, cut, geometry and the connection badge. It records outstanding worker batches, post-GC page heap, listeners, DOM nodes, long tasks, frame intervals and time from the first pending model input to an observed DOM update. Hidden and foreground samples are separate. Frame misses use the modal observed interval. No frames means no cadence result. A headless run cannot qualify display refresh.

The soak compares each tab with its first minute, allowing 8 MiB additional page heap, 20 additional listeners and 2,000 additional nodes as regression guards. These are test tolerances. Browser workers restart with their owning documents. This check does not model a worker crash inside a surviving page. For benchmark comparisons record every round, including adverse results, starting with A/A and then alternating the two builds on the same host with identical resources. Collect three 120-second repetitions per point. A smoke test or unsupported profile supplies no benchmark verdict.
