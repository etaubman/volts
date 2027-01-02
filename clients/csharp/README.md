# Volts for C#

## Five-minute quickstart

From the repository root, use a disposable local broker at the URL below. With the broker binary built, start it in another terminal with `target/debug/volts-broker`.

```sh
dotnet run --project clients/csharp/Quickstart -- ws://127.0.0.1:9000/v1/ws
```

Use .NET 8. The example prints a receipt and the highest ranked row. Inspect BrokerException.Frame for refusals. ReceiveFrameAsync keeps subsequent batch outcomes accessible. After a disconnect, open a fresh session and subscribe from the last processed bookmark. Never resend an uncertain write automatically. See the [live matrix](../../docs/SDK_CONFORMANCE.md).


Use a single asynchronous session to publish and consume JSON with .NET 8. Run the [order example](../../examples/csharp/Program.cs) from the repository root with the .NET 8 SDK and the [local broker build tools](../../examples/README.md).

```sh
./examples/run csharp
```

Look for `Snapshot` and `Live` with the same key. The example reads a working order, then checks that a fill of `25` arrives at the acknowledged offset. [Explore the C# examples](../../examples/README.md#csharp) to update a quote, select rows, observe a filter exit or stop one of two subscriptions.

The launcher uses a temporary broker. To write to `orders` on an existing development broker, run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/csharp/run.sh`.

## Build and use

The client uses `ClientWebSocket` and `System.Text.Json` from the .NET runtime. No external NuGet packages are needed.

```sh
dotnet build clients/csharp/Volts/Volts.csproj
./clients/csharp/test.sh
```

Add a reference to [Volts.csproj](Volts/Volts.csproj) as in the [example project](../../examples/csharp/FirstOrder.csproj). For a console app next to this checkout, run `dotnet add ../MyApp/MyApp.csproj reference clients/csharp/Volts/Volts.csproj`.

With a development broker listening on port 9000, put this code in `Program.cs` and run `dotnet run` from the app directory. Await each operation before starting the next on the same session.

```csharp
using System;
using Volts;

var uri = new Uri("ws://127.0.0.1:9000/v1/ws");
using var session = await VoltsSession.ConnectAsync(uri, TimeSpan.FromSeconds(10));
var key = $"CS-{Guid.NewGuid()}";
var ack = await session.PublishAsync("orders", key,
    new { region = "EMEA", status = "WORKING", filled = "0" });
Console.WriteLine($"{key} {ack.GetProperty("offset")} {ack.GetProperty("achieved")}");
```

The output shows the new key, its commit offset and the [achieved receipt level](../../docs/RECEIPT_LEVELS.md).

## Session behaviour

Pass `token:` to `ConnectAsync` for `HELLO` authentication. Use `wss://` for credentials. Inspect `Welcome` for the session ID and limits.

1. Call `SubscribeAsync(sid, topic, where)` with a unique subscription ID. Omit `where` for an unfiltered subscription. Save `accepted.GetProperty("epoch").GetUInt32()` from the returned `ACCEPTED` frame.
2. Route each `JsonElement` from `ReceiveAsync()` by `sid`. Collect all `ROWS` batches through `SNAPSHOT_END`, then apply `UPSERT` and `REMOVE` by key. Pass a shared cancellation token to bound the whole loop.
3. Call `PublishAsync(topic, key, data)` with the complete document. The SDK preserves the supplied property names and waits for the matching `ACK`. If a delivery arrives first, `ReceiveAsync()` returns it from the queue.
4. Stop the subscription with `UnsubscribeAsync(sid, epoch)`. Other subscriptions on the same session stay active.

## Handle failures

Drain the inbox regularly. It holds up to 1,024 interleaved messages or 4 MiB. Overflow, a broker `ERROR`, transport failure or in-flight cancellation closes the session. Inspect `BrokerException.Frame` for a refusal. A timeout raises `OperationCanceledException`.

The SDK never retries writes automatically. Reconcile a timed-out write before resending it. After a disconnect or a gap in `dseq`, open a new session and take a fresh snapshot.

## Reopen an application screen

Call `await session.ReconnectDxAsync(endpoints, token, stop.Token)` to close the current session and negotiate a fresh one. Pass trusted addresses in preference order. Each dial uses the session timeout. A transport failure or elapsed connection deadline advances to the next address. A broker refusal ends negotiation. Rebind the topic on the returned session. Call `await orders.GetAsync("A", saved.Cut, stop.Token)` to check that the replacement serves the same generation at or beyond your saved offset. An application must reconcile outstanding writes separately.

Pass cancellation to PagesAsync or WithCancellation. Disposing the iterator between pages cancels any open cursor using the bounded command timeout. Cancellation during socket I/O closes the session. A full delivery channel closes a pipelined connection after 1,024 deliveries or 4 MiB of queued input. Dispose the session after failure to release the unread frames.

Use `WireNumbers.UInt64(text)` to check offset strings and `WireNumbers.FixedDecimal("9007199254740993.10", 18, 2)` to validate a fixed scale. This decimal helper accepts precision 1 through 28. Keep wider schema values in canonical string form.

## Tests and coverage

`./clients/csharp/test.sh` uses the ASP.NET Core shared framework included with the .NET SDK for an ephemeral loopback WebSocket server. It exercises protocol negotiation, fragmented messages, queued deliveries, cancellation and frame limits. The standalone `WireConformance.cs` checks the golden binary fixture and rejects corrupt variants. Live sessions use [JSON WebSockets](../../docs/protocol.md).

For coverage of the client library, run `./clients/csharp/test.sh --coverage`. The script installs Coverlet 6.0.4 under `target/coverage-tools` on first use and writes a Cobertura report to `target/coverage/csharp/coverage.xml`. The separate fixture checker is outside the client assembly.
