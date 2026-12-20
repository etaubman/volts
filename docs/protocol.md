# Wire protocol & client reference

Frozen v1 schemas live under [`spec/v1/`](../spec/v1/). Subprotocol strings intentionally retain the historical `flux.*` prefix per [ADR 0001](decisions/0001-project-naming-volts.md) and requirements §6.

## Transports

| Transport | Subprotocol / framing | Default path |
|---|---|---|
| JSON WebSocket | `flux.json.v1` | `/v1/ws` on broker WS listener (default `127.0.0.1:9000`) |
| Binary WebSocket or TCP | `flux.bin.v1` | 40-byte big-endian header + extensions + payload |

Starter conformance notes: [`spec/v1/wire-conformance.md`](../spec/v1/wire-conformance.md).

## JSON session lifecycle

1. Client opens WebSocket with subprotocol `flux.json.v1`.
2. Client sends `HELLO` with `versions`, `client`, optional `capabilities`.
3. Server responds with `WELCOME` (limits, generation, policy epoch).
4. Client may `SUBSCRIBE` with `mode` (`snapshot_live`, etc.), `filter`, `bookmark` / `RESUME` cursors.
5. Server streams `ROW`, `DELTA`, `OOF`, `PROGRESS`, `GAP`, `ACK`, `ERROR` per [`spec/v1/ops.json`](../spec/v1/ops.json).

Message JSON schema: [`spec/v1/message.schema.json`](../spec/v1/message.schema.json).  
Error codes: [`spec/v1/errors.json`](../spec/v1/errors.json).

## Admin HTTP (default `127.0.0.1:9100`)

| Method | Path | Purpose |
|---|---|---|
| GET | `/healthz` | Liveness |
| GET | `/readyz` | Readiness (respects shutdown) |
| GET | `/metrics`, `/stats` | JSON counter snapshot |
| GET | `/admin/v1/policy` | Policy revision / epoch |
| GET | `/admin/v1/audit` | Audit chain |
| GET | `/admin/v1/queues` | Queue / DLQ snapshot |
| GET | `/admin/v1/diagnostics` | Broker diagnostics bundle |
| GET | `/admin/v1/cluster` | Cluster leadership view |
| GET | `/admin/v1/topics` | Topic catalog |
| GET | `/admin/v1/sow?topic=` | SOW rows for topic |
| GET | `/admin/v1/views?topic=` | Grouped views / joins metadata |
| POST | `/admin/v1/sql` | Read-only SQL (`{"sql":"..."}`) |
| POST | `/admin/v1/generation/bump` | Operator generation reset |
| POST | `/admin/v1/disk-pressure` | Test hook for disk fencing |

CORS allowlist follows `RuntimeProfileConfig` (dev allows local console origins; prod rejects `*`).

## TypeScript client

```typescript
import { VoltsSession, SnapshotEpoch } from "@volts/client";

const session = new VoltsSession({
  url: "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "app-1", client: "my-app" },
});
const welcome = await session.open();
await session.send({
  op: "SUBSCRIBE",
  rid: "sub-1",
  topic: "orders",
  mode: "snapshot_live",
  filter: "/region = 'EMEA'",
});
```

Build and test:

```bash
cd clients/typescript && npm install && npm run build && npm test
```

## Rust binary client

```rust
use volts_client::{decode_golden_payload, golden_welcome_frame};

let payload = decode_golden_payload()?;
let _frame = golden_welcome_frame();
```

Golden fixture: `fixtures/binary/golden-welcome.bin` (gate `V15`).

## Python / JVM / C# starters

See `clients/python`, `clients/java`, `clients/csharp`, and `clients/cpp` for wire conformance harnesses invoked by `volts-xtask verify --id R6_SDK`.