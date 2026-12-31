using System.Buffers;
using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text.Json;
using System.Threading.Channels;

namespace Volts;

/// <summary>
/// Pipelined Volts JSON session with a serialized writer, background reader and bounded outstanding table.
/// Queue deliveries with <see cref="ReceiveAsync"/> while commands are in flight. Do not mix this with
/// blocking <see cref="VoltsSession"/> calls on the same socket.
/// </summary>
public sealed class VoltsPipelinedSession : IAsyncDisposable, IDisposable
{
    private const string Protocol = "flux.json.v1";
    private const int MaxOutstanding = 256;
    private const int MaxOutstandingBytes = 4 * 1024 * 1024;
    private const int MaxDeliveries = 1024;
    private const int MaxDeliveryBytes = 4 * 1024 * 1024;

    private readonly WebSocket socket;
    private readonly TimeSpan timeout;
    private readonly SemaphoreSlim sendLock = new(1, 1);
    private readonly ConcurrentDictionary<string, PendingReply> outstanding = new();
    private readonly Channel<(JsonDocument Doc, int Bytes)> deliveries =
        Channel.CreateBounded<(JsonDocument, int)>(new BoundedChannelOptions(MaxDeliveries)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = true
        });
    private int deliveryBytes;
    private int outstandingBytes;
    private long sequence;
    private readonly byte[] buffer = new byte[16 * 1024];
    private readonly CancellationTokenSource lifetime = new();
    private readonly Task reader;
    private volatile bool disposed;
    private int cleanupStarted;

    private sealed class PendingReply
    {
        public required string ExpectedOp { get; init; }
        public TaskCompletionSource<JsonElement> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public long DeadlineTicks { get; init; }
        public int WireBytes { get; init; }
    }

    internal VoltsPipelinedSession(WebSocket socket, TimeSpan timeout)
    {
        this.socket = socket;
        this.timeout = timeout;
        reader = Task.Run(ReadLoopAsync);
    }

    public JsonElement Welcome { get; private set; }

    public static async Task<VoltsPipelinedSession> ConnectAsync(Uri uri, TimeSpan timeout,
        string? token = null, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
        var ws = new ClientWebSocket();
        var session = new VoltsPipelinedSession(ws, timeout);
        try
        {
            using var deadline = session.Deadline(cancellationToken);
            ws.Options.AddSubProtocol(Protocol);
            await ws.ConnectAsync(uri, deadline.Token).ConfigureAwait(false);
            if (ws.SubProtocol != Protocol) throw new InvalidDataException($"Expected {Protocol}");
            var hello = new Dictionary<string, object>
            {
                ["op"] = "HELLO", ["versions"] = new[] { 1 }, ["client"] = "volts-csharp"
            };
            if (token != null) hello["token"] = token;
            session.Welcome = await session.RequestAsync(hello, "WELCOME", deadline.Token).ConfigureAwait(false);
            if (!session.Welcome.TryGetProperty("version", out var version)
                || version.ValueKind != JsonValueKind.Number || !version.TryGetInt32(out var major) || major != 1)
                throw new InvalidDataException("Expected Volts version 1");
            return session;
        }
        catch
        {
            await session.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public Task<JsonElement> SubscribeAsync(string sid, string topic, string? where = null,
        CancellationToken cancellationToken = default)
    {
        var request = new Dictionary<string, object>
        {
            ["op"] = "SUBSCRIBE", ["topic"] = topic, ["sid"] = sid, ["mode"] = "snapshot_live"
        };
        if (where != null) request["where"] = where;
        return RequestAsync(request, "ACCEPTED", cancellationToken);
    }

    public Task<JsonElement> PublishAsync(string topic, string key, object data,
        CancellationToken cancellationToken = default) =>
        RequestAsync(new()
        {
            ["op"] = "PUBLISH", ["topic"] = topic, ["key"] = key, ["data"] = data
        }, "ACK", cancellationToken);

    public Task<string> SubmitAsync(Dictionary<string, object> request, string expectedOp,
        CancellationToken cancellationToken = default) =>
        SubmitCoreAsync(request, expectedOp, cancellationToken);

    public async Task<JsonElement> RequestAsync(Dictionary<string, object> request, string expected,
        CancellationToken cancellationToken)
    {
        var rid = await SubmitCoreAsync(request, expected, cancellationToken).ConfigureAwait(false);
        return await AwaitReplyAsync(rid, cancellationToken).ConfigureAwait(false);
    }

    private async Task<string> SubmitCoreAsync(Dictionary<string, object> request, string expectedOp,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        using var deadline = Deadline(cancellationToken);
        string rid = Interlocked.Increment(ref sequence).ToString(System.Globalization.CultureInfo.InvariantCulture);
        request["rid"] = rid;
        var wire = JsonSerializer.SerializeToUtf8Bytes(request);
        await sendLock.WaitAsync(deadline.Token).ConfigureAwait(false);
        try
        {
            await WaitForCreditAsync(wire.Length, deadline.Token).ConfigureAwait(false);
            var pending = new PendingReply
            {
                ExpectedOp = expectedOp,
                DeadlineTicks = deadline.Token.CanBeCanceled
                    ? DateTime.UtcNow.Ticks + timeout.Ticks
                    : long.MaxValue,
                WireBytes = wire.Length
            };
            if (!outstanding.TryAdd(rid, pending))
                throw new IOException("Duplicate request id");
            Interlocked.Add(ref outstandingBytes, wire.Length);
            await socket.SendAsync(wire.AsMemory(), WebSocketMessageType.Text, true, deadline.Token)
                .ConfigureAwait(false);
            return rid;
        }
        catch
        {
            ReleasePending(rid);
            throw;
        }
        finally
        {
            sendLock.Release();
        }
    }

    public async Task<JsonElement> AwaitReplyAsync(string rid, CancellationToken cancellationToken = default)
    {
        if (!outstanding.TryGetValue(rid, out var pending))
            throw new IOException("Unknown or completed request " + rid);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken, lifetime.Token);
        try
        {
            return await pending.Completion.Task.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        finally
        {
            ReleasePending(rid);
        }
    }

    public async Task<JsonElement> ReceiveAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        var item = await deliveries.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        Interlocked.Add(ref deliveryBytes, -item.Bytes);
        try
        {
            return item.Doc.RootElement.Clone();
        }
        finally
        {
            item.Doc.Dispose();
        }
    }

    private async Task WaitForCreditAsync(int bytes, CancellationToken cancellationToken)
    {
        while (outstanding.Count >= MaxOutstanding
               || (Volatile.Read(ref outstandingBytes) + bytes > MaxOutstandingBytes && outstanding.Count > 0))
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Delay(5, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task ReadLoopAsync()
    {
        try
        {
            while (!lifetime.IsCancellationRequested)
            {
                using var wait = CancellationTokenSource.CreateLinkedTokenSource(lifetime.Token);
                wait.CancelAfter(TimeSpan.FromSeconds(1));
                ReadOnlyMemory<byte> data;
                try
                {
                    data = await ReadMessageAsync(wait.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!lifetime.IsCancellationRequested)
                {
                    continue;
                }
                JsonDocument doc;
                try
                {
                    doc = JsonDocument.Parse(data);
                }
                catch (JsonException ex)
                {
                    await FailSessionAsync(new InvalidDataException("Malformed Volts frame", ex))
                        .ConfigureAwait(false);
                    return;
                }
                var frame = doc.RootElement;
                if (frame.TryGetProperty("rid", out var ridProp) && ridProp.ValueKind == JsonValueKind.String
                    && frame.TryGetProperty("op", out var opProp) && opProp.ValueKind == JsonValueKind.String)
                {
                    var rid = ridProp.GetString()!;
                    var op = opProp.GetString()!;
                    if (outstanding.TryGetValue(rid, out var pending) && (pending.ExpectedOp == op || op == "ERROR"))
                    {
                        JsonElement reply;
                        try
                        {
                            reply = VoltsSession.ParseFrame(frame);
                        }
                        catch (BrokerException error)
                        {
                            doc.Dispose();
                            pending.Completion.TrySetException(error);
                            continue;
                        }
                        var clone = reply.Clone();
                        doc.Dispose();
                        pending.Completion.TrySetResult(clone);
                        continue;
                    }
                }
                if (Interlocked.Add(ref deliveryBytes, data.Length) > MaxDeliveryBytes)
                {
                    doc.Dispose();
                    await FailSessionAsync(new IOException("Volts inbox full, resubscribe for a fresh snapshot"))
                        .ConfigureAwait(false);
                    return;
                }
                if (!deliveries.Writer.TryWrite((doc, data.Length)))
                {
                    doc.Dispose();
                    await FailSessionAsync(new IOException("Volts inbox full, resubscribe for a fresh snapshot"))
                        .ConfigureAwait(false);
                    return;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await FailSessionAsync(ex).ConfigureAwait(false);
        }
    }

    private async Task FailSessionAsync(Exception error)
    {
        if (disposed) return;
        disposed = true;
        lifetime.Cancel();
        foreach (var pending in outstanding.Values)
        {
            pending.Completion.TrySetException(new IOException(
                "Session closed with unknown outcome for outstanding command", error));
        }
        outstanding.Clear();
        Interlocked.Exchange(ref outstandingBytes, 0);
        deliveries.Writer.TryComplete(error);
        try
        {
            socket.Abort();
        }
        catch
        {
            // ignored
        }
        await Task.CompletedTask;
    }

    private void ReleasePending(string rid)
    {
        if (outstanding.TryRemove(rid, out var pending))
            Interlocked.Add(ref outstandingBytes, -pending.WireBytes);
    }

    private async Task<byte[]> ReadMessageAsync(CancellationToken cancellationToken)
    {
        var writer = new ArrayBufferWriter<byte>(buffer.Length);
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var part = await socket.ReceiveAsync(buffer.AsMemory(), cancellationToken).ConfigureAwait(false);
            if (part.MessageType == WebSocketMessageType.Close)
                throw new EndOfStreamException($"WebSocket closed ({socket.CloseStatus})");
            if (part.MessageType != WebSocketMessageType.Text)
                throw new InvalidDataException("Expected a text message");
            if (writer.WrittenCount + part.Count > 1_048_576)
                throw new InvalidDataException("Volts message exceeds size limit");
            writer.Write(buffer.AsSpan(0, part.Count));
            if (part.EndOfMessage) return writer.WrittenMemory.ToArray();
        }
    }

    private CancellationTokenSource Deadline(CancellationToken cancellationToken)
    {
        var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lifetime.Token);
        deadline.CancelAfter(timeout);
        return deadline;
    }

    public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref cleanupStarted, 1) != 0) return;
        disposed = true;
        lifetime.Cancel();
        foreach (var pending in outstanding.Values)
        {
            pending.Completion.TrySetException(new IOException(
                "Session closed with unknown outcome for outstanding command"));
        }
        outstanding.Clear();
        deliveries.Writer.TryComplete();
        try
        {
            await reader.ConfigureAwait(false);
        }
        catch
        {
            // ignored
        }
        socket.Dispose();
        lifetime.Dispose();
        sendLock.Dispose();
        while (deliveries.Reader.TryRead(out var queued)) queued.Doc.Dispose();
    }
}