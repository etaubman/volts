# Volts for TypeScript

The [order example](../../examples/typescript/orders.mts) builds a filtered view from a snapshot, publishes a fill and checks that the live row advances to the acknowledged version. Run it from the repository root with Node.js 24, npm and the [local broker build tools](../../examples/README.md).

```sh
./examples/run typescript
```

Look for `Snapshot` and `Live` with the same key. The fill moves from `0` to `25`. To use a [running development broker](../../examples/README.md#use-a-broker-you-started), run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/typescript/run.sh`. For the underlying JSON exchange, see the [plain JavaScript walkthrough](../../examples/javascript/first-order.mjs).

[Explore the TypeScript examples](../../examples/README.md#typescript) to update a quote, select working orders, observe a filter exit or recover a missed fill by bookmark.

## Install from a local checkout

Build the ES module and TypeScript declarations in this repository.

```sh
cd clients/typescript
npm ci
npm run build
npm test
```

Run `npm run coverage` in that directory to rebuild and measure V8 line, branch and function coverage. In your application, run `npm install /path/to/volts/clients/typescript` with the absolute path to the built package. The client uses the runtime's WebSocket API.

## Take a filtered snapshot

With a local development broker on port 9000, run this in an ES module. Install the delivery handler and the completion wait before subscribing. A fast broker can send the whole snapshot before the `subscribe` promise settles.

```ts
import { VoltsSession, VersionedSnapshotEpoch } from "@volts/client";

const session = new VoltsSession({
  url: "ws://127.0.0.1:9000/v1/ws",
  hello: { rid: "hello", client: "my-app" },
});
const view = new VersionedSnapshotEpoch();
const sid = "book";
try {
  await session.open();
  session.onData(frame => {
    if (frame.sid === sid) view.apply(frame);
  });
  const [, accepted] = await Promise.all([
    session.waitFor(m => m.sid === sid && m.op === "SNAPSHOT_END"),
    session.subscribe(sid, "orders", "/region = 'EMEA'"),
  ]);
  if (!view.isComplete() || view.needsResync()) throw new Error("Incomplete view");
  console.log(view.rows.size, "EMEA orders");
  if (accepted.epoch !== undefined) await session.unsubscribe(sid, accepted.epoch);
} finally {
  session.close();
}
```

An empty topic gives a complete view with zero rows. Keep the session and subscription open to apply live changes. Use one reducer per subscription. A jump in `dseq` signals a delivery gap. A key's version can legitimately skip numbers when other keys change.

## Session lifecycle

| Call | What to expect |
|---|---|
| `open()` | Creates the socket and validates the v1 `WELCOME`. Supply `hello.token` over `wss://` for a protected broker. |
| `publish(topic, key, data)` | Sends a full document and returns its `ACK`. Check `achieved` for [durability](../../docs/RECEIPT_LEVELS.md). |
| `subscribe(sid, topic, where)` | Returns `ACCEPTED`. Use its `epoch` to unsubscribe later. |
| `onData(handler)` | Observes every incoming frame, including replies. Call the returned function to detach the handler. |
| `waitFor(predicate)` | Resolves on a future match. Register the wait before triggering the operation. An update can precede its `ACK`. |
| `send(frame)` | Returns the first reply with the same `rid`, including `ERROR`. Without an ID it resolves immediately with `UNKNOWN`. |
| `close()` | Rejects pending waits and closes the socket. Create a new session for the next connection. |

The command helpers generate `sdk-…` request IDs and reject unexpected replies with `VoltsError`. Inspect `error.frame` for details. When sending raw frames, use distinct string IDs and check `reply.op`. Each open, request and delivery wait defaults to 10 seconds. Set `timeoutMs` to change this. A timed-out write may have committed.

## Repair a live view

Pass `onRepair` to [VersionedSnapshotEpoch](src/versioned_reducer.ts) to learn when a key needs a fresh image or the view needs a full snapshot. The application initiates recovery. Check `isPaused(key)` and `needsResync()` before presenting data as current. After a disconnect, open a new session and resubscribe.

Offsets and versions can exceed JavaScript’s safe integer range. Keep them as strings or convert them to `BigInt`. The row types assume string fields. Validate any numeric or nested values in actual documents.

## Inspect native quote fixtures

`decodeSbeQuote(bytes)` and `decodeProtobufQuote(bytes)` accept a single business body from the [fixed quote corpus](../../spec/sbe/v1/README.md). They return exact `bigint` quantities and timestamps and a decimal-string price. Use `JSON.stringify(quoteJson(quote))` for an export that keeps full precision. The [fixture tests](src/native_quote.test.ts) check values above 2⁵³, integer limits, malformed padding and field tags. These reference readers are scoped to the pinned quote schema. Browser sessions continue to use JSON.

Use `decodeBidAskQuote(bytes)` for the separate [AAPL bid/ask fixture](../../spec/sbe/v1/fixed.md). It preserves six decimal places and a `bigint` timestamp. Export this shape with `JSON.stringify({ ...row, eventTime: row.eventTime.toString() })`.
