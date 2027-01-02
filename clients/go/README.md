# Volts for Go

## Five-minute quickstart

From the repository root, use a disposable local broker at the URL below. With the broker binary built, start it in another terminal with `target/debug/volts-broker`.

```sh
cd clients/go
go run ./cmd/quickstart ws://127.0.0.1:9000/v1/ws
```

Use Go 1.23 or later. The example waits for a matching publish receipt. ConnectStream provides ordered Send and Receive on its own socket. Use errors.As to inspect *FrameError or *BrokerError. After a disconnect, open a fresh session and subscribe from the last processed bookmark. Never resend an uncertain write automatically. See the [live matrix](../../docs/SDK_CONFORMANCE.md).
