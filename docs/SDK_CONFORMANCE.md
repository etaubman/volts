# Live JSON SDK parity

Run from the repository root on Linux with Python 3.11+, Rust (repository toolchain), and the selected SDK toolchain. Use a virtual environment for Python. The first build needs access to dependency mirrors. No running server or credentials are required.

```sh
python3 -m pip install -r clients/conformance/requirements.txt
bash clients/conformance/run.sh typescript
```

Available targets are `typescript`.

**Pass** means every listed case ran through the public SDK session against an isolated broker. **Partial** means a subset passed. **Missing** means no passing evidence in this suite, including clients awaiting an adapter. This measures application access to frames, not the presence of a typed convenience method for each command. See the [capability guide](CLIENT_CAPABILITY_MATRIX.md) for other APIs.

| Feature and fixture names | TypeScript | Python | Java | C# | Go | C | C++ | React |
|---|---|---|---|---|---|---|---|---|
| Connect and token authentication · auth, auth-refusal | pass | missing | missing | missing | missing | missing | missing | missing |
| Write receipts and per-entry outcomes · publish, batch | pass | missing | missing | missing | missing | missing | missing | missing |
| SOW then live · snapshot | pass | missing | missing | missing | missing | missing | missing | missing |
| Rank and move · orderBy, sort, sort-array | pass | missing | missing | missing | missing | missing | missing | missing |
| Unknown viewport field · unknown-key | pass | missing | missing | missing | missing | missing | missing | missing |
| Exact feed · changes, commit-wake | pass | missing | missing | missing | missing | missing | missing | missing |
| Reconnect and named replay · bookmark | pass | missing | missing | missing | missing | missing | missing | missing |
| Repair on active session · resume | pass | missing | missing | missing | missing | missing | missing | missing |
| Mutation and whole PATCH rejection · patch, patch-atomic, patch-version | pass | missing | missing | missing | missing | missing | missing | missing |
| Structured refusals · auth-refusal, unknown-key, slow-refusal | pass | missing | missing | missing | missing | missing | missing | missing |
| Slow consumer · slow-policy, slow-refusal, pressure | pass | missing | missing | missing | missing | missing | missing | missing |

## Contract and adapter rules

- [v1 lifecycle and commands](protocol.md) and the [error catalog](../spec/v1/errors.json) govern the JSON cases. Check request IDs and exact decimal strings. An undecodable operation rejects the entire PATCH. A publish BATCH has separate member outcomes.
- [Negotiation](../spec/dx/README.md) uses numeric versions in WELCOME.extensions. The changefeed runs once with ordinary polling and once with the broker's opt-in commit wake. Neither test assumes a latency budget.
- [Replay](protocol.md#bookmarks) opens a fresh connection, negotiates again and subscribes after the processed bookmark. RESUME operates on an existing subscription. There is no automatic retry of an uncertain write.
- [Slow consumers](protocol.md#slow-consumers) includes an actual queue overflow. The driver pauses only its own reader process, writes from a separate load generator, then checks the broker's disconnect refusal. Rebuild from a processed position after a gap.
- [Fixtures](../clients/fixtures/live.json) are ordered scenarios. Each owns a fresh broker. An open step replaces the named peer and supplies its test token. The adapter takes URL and token arguments, prints WELCOME or the refusal, then reads one line per step. Send a nonempty line as JSON. Return the next frame for each line, including empty reads. Print one JSON object per line, retaining error details. EOF closes the session. Only heartbeats and the pressure test's queued UPSERTs are drained. Expected objects are subsets, arrays have exact length and order, and scalar types are significant.

These checks cover the rows above. They do not qualify every optional extension, replicated failover, binary codecs or package distribution.
