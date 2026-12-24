# Volts for TypeScript

The client uses the runtime's WebSocket API and ships as an ES module with TypeScript declarations. From the repository root, run `./examples/run typescript` for a temporary broker and a [filtered order subscription](../../examples/typescript/orders.mts) on Node.js 24+. The [JavaScript example](../../examples/javascript/first-order.mjs) walks through the wire protocol with no package dependencies.

## Install from a local checkout

```sh
cd clients/typescript
npm ci
npm run build
npm test
```

Run `npm run coverage` in the same directory with Node.js 24 to rebuild and report V8 line, branch and function coverage for the compiled SDK. Tests import the public entry point and exercise all runtime modules.

In a separate application, run `npm install /path/to/volts/clients/typescript` after the build. Import the local package with `import { VoltsSession } from "@volts/client"`. This checkout uses no published package.

## Session lifecycle

- Construct `new VoltsSession({ url, hello: { rid: "hello", client: "my-app" } })` and await `session.open()` for a v1 WELCOME. For a protected broker use `wss://` and supply `hello.token`.
- `await session.publish(topic, key, data)` returns an ACK. `await session.subscribe(sid, topic, where)` returns ACCEPTED for a snapshot and live subscription. Pass its epoch to `session.unsubscribe(sid, epoch)`. These helpers generate `sdk-...` request IDs and throw `VoltsError` on refusals. Inspect `error.frame` for details.
- `session.send(frame)` waits for the first reply with the same `rid`. Use unique string IDs and check `reply.op`, including `ERROR`. Sending without an ID resolves with `UNKNOWN` immediately.
- `session.onData(handler)` observes all frames, including replies. Its return value removes the handler. Route by `sid` before applying a frame to `VersionedSnapshotEpoch`. Inspect `onRepair` or `needsResync()` before using the resulting view.
- Register `session.waitFor(predicate)` before sending a request to observe a particular future frame. A publisher ACK and the corresponding live change can arrive in either order.
- Opening, sending with an ID and waiting for a delivery each time out after 10 seconds by default. Override with `timeoutMs`. A timed out write may still have committed.
- Call `session.close()` in a finally block. A disconnect rejects pending waits. Create a new session and resubscribe for a fresh snapshot when reconnecting.

Wire offsets and versions may exceed the safe integer range. Keep them as strings or use `BigInt`. The row declarations assume string fields. Validate values when consuming documents containing other JSON types.
