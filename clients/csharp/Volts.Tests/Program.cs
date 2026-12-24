using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Volts;

static void Check(bool ok)
{
    if (!ok) throw new Exception("Unexpected session result");
}

var timeout = TimeSpan.FromSeconds(2);
var socket = new ScriptSocket(
    """{"op":"UPSERT","sid":"first"}""",
    """{"op":"ACK","rid":"another"}""",
    """{"op":"ACK","rid":"1","offset":"8"}""",
    """{"op":"ERROR","rid":"2","code":"BAD_SCHEMA"}""");
using (var session = new VoltsSession(socket, timeout))
{
    var ack = await session.PublishAsync("orders", "a\"b", new { amount = 25 });
    Check(ack.GetProperty("offset").GetString() == "8");
    Check(socket.Sent.GetProperty("key").GetString() == "a\"b");
    Check(socket.Sent.GetProperty("data").GetProperty("amount").GetInt32() == 25);
    Check((await session.ReceiveAsync()).GetProperty("sid").GetString() == "first");
    Check((await session.ReceiveAsync()).GetProperty("rid").GetString() == "another");
    try
    {
        await session.SubscribeAsync("second", "other", "/region = 'EMEA'");
        throw new Exception("Expected refusal");
    }
    catch (BrokerException error)
    {
        Check(error.Frame.GetProperty("code").GetString() == "BAD_SCHEMA");
        Check(socket.Closed);
    }
}

foreach (var malformed in new[] { "{}", "null", "[]", "{" })
{
    using var session = new VoltsSession(new ScriptSocket(malformed), timeout);
    try
    {
        await session.ReceiveAsync();
        throw new Exception($"Accepted {malformed}");
    }
    catch (InvalidDataException) { }
    catch (JsonException) { }
}

var stalled = new ScriptSocket("""{"op":"PROGRESS"}""");
using (var session = new VoltsSession(stalled, TimeSpan.FromMilliseconds(100)))
{
    try
    {
        await session.PublishAsync("orders", "id", new { });
        throw new Exception("Expected timeout");
    }
    catch (OperationCanceledException) { Check(stalled.Closed); }
}
Console.WriteLine("csharp_session_tests_ok");

// Force fragmentation at arbitrary byte boundaries, including inside strings.
sealed class ScriptSocket(params string[] frames) : WebSocket
{
    private readonly Queue<byte[]> messages = new(frames.Select(Encoding.UTF8.GetBytes));
    private int position;
    public JsonElement Sent { get; private set; }
    public bool Closed { get; private set; }

    public override Task SendAsync(ArraySegment<byte> data, WebSocketMessageType type, bool last,
        CancellationToken cancellationToken)
    {
        Sent = JsonSerializer.Deserialize<JsonElement>(data.AsSpan());
        return Task.CompletedTask;
    }

    public override async Task<WebSocketReceiveResult> ReceiveAsync(ArraySegment<byte> buffer,
        CancellationToken cancellationToken)
    {
        if (messages.Count == 0) await Task.Delay(Timeout.Infinite, cancellationToken);
        var message = messages.Peek();
        int count = Math.Min(3, message.Length - position);
        message.AsSpan(position, count).CopyTo(buffer.AsSpan());
        position += count;
        bool last = position == message.Length;
        if (last)
        {
            messages.Dequeue();
            position = 0;
        }
        return new WebSocketReceiveResult(count, WebSocketMessageType.Text, last);
    }

    public override void Dispose() => Closed = true;
    public override void Abort() => Dispose();
    public override WebSocketState State => Closed ? WebSocketState.Closed : WebSocketState.Open;
    public override string SubProtocol => "flux.json.v1";
    public override WebSocketCloseStatus? CloseStatus => null;
    public override string? CloseStatusDescription => null;
    public override Task CloseAsync(WebSocketCloseStatus status, string? reason,
        CancellationToken token) => throw new NotSupportedException();
    public override Task CloseOutputAsync(WebSocketCloseStatus status, string? reason,
        CancellationToken token) => throw new NotSupportedException();
}
