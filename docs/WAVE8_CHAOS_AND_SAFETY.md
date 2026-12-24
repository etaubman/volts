# Wave 8 — chaos, fuzzing, and adversarial AI safety (Slot 3)

American English stakeholder summary for the VOLTS control plane (`control-plane/volts/`).

## Threat model

Untrusted inputs arrive from:

- AI agent and copilot WebSocket `PUBLISH` frames (prompt injection, topic escalation, oversized JSON).
- Malformed wire codecs (binary `flux.bin.v1` and JSON `flux.json.v1`).
- Subscriber reconnect storms (duplicate SOW deltas, regressing snapshot sequences).
- Runaway agent loops (publish/command floods).

**Goals:** fail closed, bounded memory, no panics on arbitrary bytes, core trading topics (`td.orders`, `td.executions`, `td.control`) isolated from AI telemetry backpressure.

## Deliverables (10 items)

| # | Capability | Primary location | Verification |
| --- | --- | --- | --- |
| 1 | Adversarial prompt/payload hardening | `volts-agent::adversarial`, broker `safety_gate` | `wave8_safety_and_chaos` WS test |
| 2 | Deterministic chaos injection suite | `volts-broker::chaos_inject` | unit + integration tests |
| 3 | Fuzz-style codec/filter/bookmark tests | `volts-protocol::wave8_fuzz`, `volts-model`, `bookmarks` | `cargo test -p volts-protocol` etc. |
| 4 | Agent quotas, circuit breaker, dual-control | `volts-agent::agent_quota` | unit tests |
| 5 | SOW replay / split-brain invariants | `volts-agent::sow_resilience` | unit + integration |
| 6 | AI stall/flood isolation vs core trading | `ai_fanout`, `health_backpressure::copilot_isolation_finding` | Wave 6 + Wave 8 tests |
| 7 | Safety telemetry admin endpoint | `GET /admin/v1/safety` | integration test |
| 8 | Async cancel / task leak guard | `volts-agent::async_guard` | tokio tests |
| 9 | Rustdoc invariants | crate module docs + this file | doc review |
| 10 | CI gates | workspace | `cargo fmt`, `clippy -D warnings`, `cargo test --workspace` |

## Operator visibility

```bash
curl -s "http://127.0.0.1:19852/admin/v1/safety" | jq .
```

Returns Wave 8 counters, per-agent quota snapshot, and recent blocked adversarial attempts.

## Safety invariants (must hold)

1. Decoders return errors, never panic, on truncated or corrupted frames.
2. Agent publishes to `admin.*`, `td.control`, or replication namespaces are rejected with `ADVERSARIAL_BLOCKED`.
3. Copilot queries over 8 KiB or containing injection markers are rejected before broker commit.
4. SOW catch-up drops duplicate delta offsets and rejects snapshot sequence regression.
5. Chaos perturbation truncates queues to a configured maximum (default 64–128 entries).
6. Open agent quota circuits reject further publishes with `AGENT_QUOTA`.
7. Destructive admin actions require two distinct approvers on a non-expired `DualControlTicket`.
8. `AsyncTaskRegistry::leaked_estimate()` is zero after tracked tasks complete in tests.
9. AI telemetry slow drops may rise while core trading slow disconnects stay at zero (`wave8_ai_isolated` finding).

## Test commands

```bash
cd control-plane/volts
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```