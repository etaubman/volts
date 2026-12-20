# Wire conformance starter (R6.3)

Cross-language SDKs must pass the same golden artifacts before being called supported.

## Subprotocols

| Transport | Subprotocol / framing |
|---|---|
| WebSocket JSON | `flux.json.v1` on path `/v1/ws` |
| WebSocket / TCP binary | `flux.bin.v1`, 40-byte big-endian header then extensions + payload |

## Golden fixtures

| Fixture | Purpose |
|---|---|
| `fixtures/binary/golden-welcome.bin` | V15 golden `WELCOME` frame (`volts-protocol::golden_welcome_frame`) |

## Conformance matrix (R6_SDK)

| Area | JSON WS | Binary | Notes |
|---|---|---|---|
| HELLO / WELCOME | required | required | Session limits + policy epoch on JSON |
| SOW subscribe | required | starter | `mode=snapshot_live` |
| Delta / OOF | starter | starter | Exercise via `DeliveryMode` fixtures in oracle tests |
| Bookmark replay | required | n/a | `RESUME` with cursor map |
| Queues | starter | n/a | Admin `/admin/v1/queues` + storage gates |
| Auth / policy epoch | required | starter | `policyEpoch` on WELCOME |

## Commands

```bash
cargo run --locked -p volts-xtask --release -- verify --id R6_SDK
```

Produces evidence under `target/evidence/R6_SDK/`.