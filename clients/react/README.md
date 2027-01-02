# Volts for React

## Five-minute quickstart

From the repository root, use a disposable local broker at the URL below. With the broker binary built, start it in another terminal with `target/debug/volts-broker`.

```sh
npm ci --prefix clients/typescript && npm run build --prefix clients/typescript
npm ci --prefix clients/react && npm run build --prefix clients/react
node clients/react/quickstart.mjs ws://127.0.0.1:9000/v1/ws
```

Use Node 22. This example mounts a button in the test renderer and clicks it once. The hook observes receipts and deliveries until unmount. The caller owns the session and checks the returned frame for ERROR. After a disconnect, open a fresh session and subscribe from the last processed bookmark. Never resend an uncertain write automatically. See the [live matrix](../../docs/SDK_CONFORMANCE.md).
