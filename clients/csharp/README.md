# Volts for C#

Run the [order example](../../examples/csharp/Program.cs) with a temporary broker from the repository root.

```sh
./examples/run csharp
```

The example publishes a working order, reads its filtered snapshot, publishes a fill and compares the delivered version to the publisher's ACK. To use an existing development broker, run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/csharp/run.sh`. This writes to the `orders` topic.

## Build and use

Install the .NET 8 SDK. The client uses `ClientWebSocket` and `System.Text.Json` from the .NET runtime. No external NuGet packages are needed.

```sh
dotnet build clients/csharp/Volts/Volts.csproj
./clients/csharp/test.sh
```

Add a project reference to [Volts.csproj](Volts/Volts.csproj) as in the [example project](../../examples/csharp/FirstOrder.csproj). Await each operation before starting the next on the same session.

```csharp
using Volts;

var uri = new Uri("ws://127.0.0.1:9000/v1/ws");
using var session = await VoltsSession.ConnectAsync(uri, TimeSpan.FromSeconds(10));
var ack = await session.PublishAsync("orders", "order-42",
    new { region = "EMEA", status = "WORKING", filled = "0" });
Console.WriteLine(ack.GetProperty("offset"));
```

## Session behaviour

- Supply an optional `token` argument to `ConnectAsync` for HELLO authentication. Use `wss://` for credentials. Inspect `Welcome` for the session ID and limits.
- `SubscribeAsync(sid, topic, where)` returns the matching ACCEPTED frame. Choose a unique subscription ID. Omit `where` for an unfiltered subscription. Keep the epoch for `UnsubscribeAsync(sid, epoch)`.
- `ReceiveAsync()` returns one `JsonElement`. Route frames by `sid`, collect all ROWS batches through SNAPSHOT_END and then handle UPSERT and REMOVE. Pass a shared cancellation token to bound the duration of a loop.
- `PublishAsync(topic, key, data)` serialises the document using the supplied property names and waits for the matching ACK. The session retains interleaved frames in arrival order up to 1,024 messages or 4 MiB. Drain them with `ReceiveAsync()`.
- On broker ERROR inspect `BrokerException.Frame`. A broker error, inbox overflow, transport failure or in-flight cancellation closes the session. Timeouts raise `OperationCanceledException`. A timed-out write may already have succeeded. The SDK does not retry. Open a fresh session and take a new snapshot on disconnect or a gap in `dseq`.

## Tests and coverage

`./clients/csharp/test.sh` uses the ASP.NET Core shared framework included with the .NET SDK for an ephemeral loopback WebSocket server. It exercises protocol negotiation, fragmented messages, queued deliveries, cancellation and frame limits. The standalone `WireConformance.cs` checks the golden binary fixture and rejects corrupt variants. Live sessions use [JSON WebSockets](../../docs/protocol.md).

For coverage of the client library, run `./clients/csharp/test.sh --coverage`. The script installs Coverlet 6.0.4 under `target/coverage-tools` on first use and writes a Cobertura report to `target/coverage/csharp/coverage.xml`. The separate fixture checker is outside the client assembly.
