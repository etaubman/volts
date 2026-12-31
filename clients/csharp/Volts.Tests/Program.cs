using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Volts;

internal static partial class Program
{
    static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);
    const string Ack = """{"op":"ACK","rid":"1","offset":"8"}""";

    static void Check(bool ok, [System.Runtime.CompilerServices.CallerArgumentExpression("ok")] string? expr = null)
    {
        if (!ok) throw new Exception($"Unexpected session result: {expr}");
    }

    static async Task<T> Fails<T>(Func<Task> action) where T : Exception
    {
        try { await action(); }
        catch (T e) { return e; }
        throw new Exception($"Expected {typeof(T).Name}");
    }

    static async Task PipelinedReplies()
    {
        await using var session = new VoltsPipelinedSession(new PipelineScriptSocket(), Timeout);
        var rid1 = await session.SubmitAsync(new() { ["op"] = "PUBLISH", ["topic"] = "orders" }, "ACK");
        var rid2 = await session.SubmitAsync(new() { ["op"] = "PUBLISH", ["topic"] = "orders" }, "ACK");
        Check((await session.AwaitReplyAsync(rid1)).GetProperty("offset").GetString() == "1");
        Check((await session.AwaitReplyAsync(rid2)).GetProperty("offset").GetString() == "2");
        Check((await session.ReceiveAsync()).GetProperty("op").GetString() == "PROGRESS");
    }

    static async Task PipelineOverflow()
    {
        var script = new PipelineScriptSocket();
        await using var session = new VoltsPipelinedSession(script, Timeout);
        using var stop = new CancellationTokenSource();
        var pending = session.ReceiveAsync(stop.Token);
        stop.Cancel();
        await Fails<OperationCanceledException>(() => pending);
        for (var i = 0; i < 1025; ++i) script.Deliver();
        await script.Aborted.Task.WaitAsync(Timeout);
        await Fails<ObjectDisposedException>(() => session.ReceiveAsync());
        await session.DisposeAsync();
        Check(script.Disposals == 1);
    }

    static async Task CorrelatedReplies()
    {
        var socket = new ScriptSocket(
            """{"op":"UPSERT","sid":"first","key":"東京"}""",
            """{"op":"ACK","rid":"another"}""",
            """{"op":"PROGRESS","rid":"1"}""", Ack,
            """{"op":"ERROR","rid":"2","code":"BAD_SCHEMA"}""");
        using var session = new VoltsSession(socket, Timeout);
        var ack = await session.PublishAsync("orders", "a\"b", new { amount = 25 });
        Check(ack.GetProperty("offset").GetString() == "8");
        Check(socket.Sent.GetProperty("key").GetString() == "a\"b");
        Check(socket.Sent.GetProperty("data").GetProperty("amount").GetInt32() == 25);

        // Cancellation before starting an operation must leave the oldest queued update intact.
        var cancelled = new CancellationToken(true);
        await Fails<OperationCanceledException>(() => session.ReceiveAsync(cancelled));
        await Fails<OperationCanceledException>(() => session.PublishAsync("orders", "secret", new { }, cancelled));
        Check(!socket.Closed && socket.Sends == 1);
        var update = await session.ReceiveAsync();
        Check(update.GetProperty("sid").GetString() == "first");
        Check(update.GetProperty("key").GetString() == "東京");
        Check((await session.ReceiveAsync()).GetProperty("rid").GetString() == "another");
        Check((await session.ReceiveAsync()).GetProperty("op").GetString() == "PROGRESS");

        var refusal = await Fails<BrokerException>(() => session.SubscribeAsync("second", "other", "/region = 'EMEA'"));
        Check(refusal.Frame.GetProperty("code").GetString() == "BAD_SCHEMA");
        Check(socket.Sent.GetProperty("rid").GetString() == "2");
        Check(socket.Closed);
        await Fails<ObjectDisposedException>(() => session.ReceiveAsync());
        await Fails<ObjectDisposedException>(() => session.PublishAsync("orders", "a", new { }));
        session.Dispose();
        Check(socket.Disposals == 1);
    }

    static async Task Subscriptions()
    {
        var socket = new ScriptSocket(
            """{"op":"ACCEPTED","rid":"1","sid":"a","epoch":42}""",
            """{"op":"ROWS","sid":"a"}""",
            """{"op":"SNAPSHOT_END","sid":"a"}""",
            """{"op":"ACCEPTED","rid":"2","sid":"b"}""",
            """{"op":"END","sid":"a"}""",
            """{"op":"ACK","rid":"3"}""",
            """{"op":"UPSERT","sid":"b"}""");
        using var session = new VoltsSession(socket, Timeout);
        const string filter = "/region = 'EMEA'";
        var accepted = await session.SubscribeAsync("a", "orders", filter);
        Check(socket.Sent.GetProperty("mode").GetString() == "snapshot_live");
        Check(socket.Sent.GetProperty("where").GetString() == filter);
        await session.SubscribeAsync("b", "orders");
        Check(!socket.Sent.TryGetProperty("where", out _));
        await session.UnsubscribeAsync("a", accepted.GetProperty("epoch").GetUInt32());
        Check(socket.Sent.GetProperty("op").GetString() == "UNSUBSCRIBE");
        Check(socket.Sent.GetProperty("sid").GetString() == "a");
        Check(socket.Sent.GetProperty("epoch").GetUInt32() == 42);
        foreach (var op in new[] { "ROWS", "SNAPSHOT_END", "END", "UPSERT" })
            Check((await session.ReceiveAsync()).GetProperty("op").GetString() == op);
    }

    static async Task InboxLimit(int count, int length)
    {
        var row = """{"op":"ROWS"}""".PadRight(length);
        var frames = Enumerable.Repeat(row, count)
            .Concat(new[] { Ack, row, """{"op":"ACK","rid":"2"}""", row }).ToArray();
        var socket = new ScriptSocket(frames) { FragmentSize = 16384 };
        using var session = new VoltsSession(socket, Timeout);
        await session.PublishAsync("orders", "a", new { });
        Check((await session.ReceiveAsync()).GetProperty("op").GetString() == "ROWS");
        await session.PublishAsync("orders", "b", new { }); // Reuse space released by ReceiveAsync.
        var overflow = await Fails<IOException>(() => session.PublishAsync("orders", "c", new { }));
        Check(overflow.Message.Contains("inbox full") && socket.Closed);
    }

    static async Task ReceiveFails<T>(ScriptSocket socket) where T : Exception
    {
        using var session = new VoltsSession(socket, Timeout);
        await Fails<T>(() => session.ReceiveAsync());
        Check(socket.Closed);
    }

    static async Task Main()
    {
        WireFixtureHarness.Run();
        GoldenFrame();
        await CorrelatedReplies();
        await Subscriptions();
        await InboxLimit(1024, 32);
        await InboxLimit(4, 1024 * 1024);
        foreach (var text in new[] { "{}", "null", "[]", """{"op":null}""", """{"op":3}""" })
            await ReceiveFails<InvalidDataException>(new ScriptSocket(text));
        await ReceiveFails<JsonException>(new ScriptSocket("{"));
        await ReceiveFails<BrokerException>(new ScriptSocket("""{"op":"ERROR"}"""));
        await ReceiveFails<EndOfStreamException>(new ScriptSocket("") { Kind = WebSocketMessageType.Close });
        await ReceiveFails<InvalidDataException>(new ScriptSocket("data") { Kind = WebSocketMessageType.Binary });
        await ReceiveFails<InvalidDataException>(new ScriptSocket(new string('x', 1_048_577)) { FragmentSize = 16384 });

        var stalled = new ScriptSocket("""{"op":"PROGRESS"}""");
        using (var session = new VoltsSession(stalled, TimeSpan.FromMilliseconds(100)))
        {
            await Fails<OperationCanceledException>(() => session.PublishAsync("orders", "id", new { }));
            Check(stalled.Closed);
        }

        await PipelinedReplies();
        await PipelineOverflow();
        await Loopback();
        Console.WriteLine("csharp_session_tests_ok");
    }

    static void GoldenFrame()
    {
        var frame = File.ReadAllBytes("fixtures/binary/golden-welcome.bin");
        WireConformance.Validate(frame);
        static void Reject(byte[] bytes)
        {
            try { WireConformance.Validate(bytes); }
            catch (InvalidOperationException) { return; }
            throw new Exception("Accepted invalid WELCOME fixture");
        }
        Reject(frame[..43]);
        // Corrupt the length, version, command, extension length or payload.
        foreach (var index in new[] { 3, 4, 5, 43, frame.AsSpan().IndexOf("WELCOME"u8) })
        {
            var changed = (byte[])frame.Clone();
            changed[index] ^= 1;
            Reject(changed);
        }
    }
}

// Force fragmentation at arbitrary byte boundaries, including inside Unicode strings.
sealed class PipelineScriptSocket : WebSocket
{
    private readonly Channel<byte[]> ready = Channel.CreateUnbounded<byte[]>();

    public override Task SendAsync(ArraySegment<byte> data, WebSocketMessageType type, bool last,
        CancellationToken cancellationToken)
    {
        var rid = JsonSerializer.Deserialize<JsonElement>(data.AsSpan()).GetProperty("rid").GetString()!;
        ready.Writer.TryWrite(
            Encoding.UTF8.GetBytes($"{{\"op\":\"ACK\",\"rid\":\"{rid}\",\"offset\":\"{rid}\"}}"));
        if (rid == "2") ready.Writer.TryWrite("""{"op":"PROGRESS","rid":"9"}"""u8.ToArray());
        return Task.CompletedTask;
    }

    public override async Task<WebSocketReceiveResult> ReceiveAsync(ArraySegment<byte> buffer,
        CancellationToken cancellationToken)
    {
        var message = await ready.Reader.ReadAsync(cancellationToken);
        message.AsSpan().CopyTo(buffer);
        return new WebSocketReceiveResult(message.Length, WebSocketMessageType.Text, true);
    }

    public int Disposals { get; private set; }
    public TaskCompletionSource Aborted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public void Deliver() => ready.Writer.TryWrite("""{"op":"PROGRESS"}"""u8.ToArray());
    public override void Dispose() => Disposals++;
    public override void Abort() => Aborted.TrySetResult();
    public override WebSocketState State => WebSocketState.Open;
    public override string SubProtocol => "flux.json.v1";
    public override WebSocketCloseStatus? CloseStatus => null;
    public override string? CloseStatusDescription => null;
    public override Task CloseAsync(WebSocketCloseStatus status, string? reason,
        CancellationToken token) => throw new NotSupportedException();
    public override Task CloseOutputAsync(WebSocketCloseStatus status, string? reason,
        CancellationToken token) => throw new NotSupportedException();
}

sealed class ScriptSocket(params string[] frames) : WebSocket
{
    private readonly Queue<byte[]> messages = new(frames.Select(Encoding.UTF8.GetBytes));
    private int position;
    public int FragmentSize { get; init; } = 3;
    public WebSocketMessageType Kind { get; init; } = WebSocketMessageType.Text;
    public JsonElement Sent { get; private set; }
    public int Sends { get; private set; }
    public int Disposals { get; private set; }
    public bool Closed => Disposals != 0;

    public override Task SendAsync(ArraySegment<byte> data, WebSocketMessageType type, bool last,
        CancellationToken cancellationToken)
    {
        Sends++;
        cancellationToken.ThrowIfCancellationRequested();
        Sent = JsonSerializer.Deserialize<JsonElement>(data.AsSpan());
        return Task.CompletedTask;
    }

    public override async Task<WebSocketReceiveResult> ReceiveAsync(ArraySegment<byte> buffer,
        CancellationToken cancellationToken)
    {
        if (messages.Count == 0) await Task.Delay(Timeout.Infinite, cancellationToken);
        var message = messages.Peek();
        int count = Math.Min(Math.Min(FragmentSize, buffer.Count), message.Length - position);
        message.AsSpan(position, count).CopyTo(buffer.AsSpan());
        position += count;
        bool last = position == message.Length;
        if (last)
        {
            messages.Dequeue();
            position = 0;
        }
        return new WebSocketReceiveResult(count, Kind, last);
    }

    public override void Dispose() => Disposals++;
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
