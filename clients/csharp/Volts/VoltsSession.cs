using System.Buffers;
using System.Net.WebSockets;
using System.Text.Json;

namespace Volts;

/// <summary>A single-caller Volts JSON WebSocket session.</summary>
/// <remarks>
/// Await each call before starting the next. Commands read their own replies
/// and queue interleaved events for <see cref="ReceiveAsync"/>. Use a
/// <c>using</c> declaration to dispose of the session when finished.
/// For pipelined commands use <see cref="VoltsPipelinedSession"/>.
/// A broker error, transport failure, inbox overflow or cancellation during
/// I/O closes the session. Reconnect and rebuild affected views.
/// </remarks>
public sealed partial class VoltsSession : IDisposable
{
    private const string Protocol = "flux.json.v1";
    private readonly WebSocket socket;
    private readonly TimeSpan timeout;
    private readonly Queue<(JsonDocument Doc, int Bytes)> pending = new();
    private readonly byte[] buffer = new byte[16 * 1024];
    private int pendingBytes;
    private long sequence;
    private bool disposed;

    /// <summary>Broker session metadata and negotiated limits.</summary>
    public JsonElement Welcome { get; private set; }

    internal VoltsSession(WebSocket socket, TimeSpan timeout)
    {
        this.socket = socket;
        this.timeout = timeout;
    }

    /// <summary>Negotiate the subprotocol and complete HELLO before returning.</summary>
    public static async Task<VoltsSession> ConnectAsync(Uri uri, TimeSpan timeout,
        string? token = null, CancellationToken cancellationToken = default) =>
        await ConnectAsync(uri, timeout, token, cancellationToken, 1, 0).ConfigureAwait(false);

    /// <inheritdoc cref="ConnectAsync(Uri, TimeSpan, string?, CancellationToken)"/>
    internal static async Task<VoltsSession> ConnectAsync(Uri uri, TimeSpan timeout, string? token,
        CancellationToken cancellationToken, int prefetchMessages, int prefetchChars, bool dx = false,
        bool streams = false)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
        var ws = new ClientWebSocket();
        var session = new VoltsSession(ws, timeout);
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
            if (dx) hello["capabilities"] = new[] { "dx_extensions_v1", "dx_read_v1", "dx_query_v1" };
            if (streams) hello["capabilities"] = new[]
                { "dx_extensions_v1", "dx_read_v1", "dx_query_v1", "dx_changefeed_v1" };
            if (token != null) hello["token"] = token;
            session.Welcome = await session.RequestAsync(hello, "WELCOME", deadline.Token).ConfigureAwait(false);
            if (!session.Welcome.TryGetProperty("version", out var version)
                || version.ValueKind != JsonValueKind.Number || !version.TryGetInt32(out var major) || major != 1)
                throw new InvalidDataException("Expected Volts version 1");
            if (streams && !session.Supports("dx_changefeed_v1"))
                throw new NotSupportedException("UNSUPPORTED_CAPABILITY");
            return session;
        }
        catch
        {
            session.Dispose();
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

    public Task<JsonElement> UnsubscribeAsync(string sid, uint epoch,
        CancellationToken cancellationToken = default) =>
        RequestAsync(new() { ["op"] = "UNSUBSCRIBE", ["sid"] = sid, ["epoch"] = epoch },
            "ACK", cancellationToken);

    public Task<JsonElement> ReceiveAsync(CancellationToken cancellationToken = default) =>
        ReceiveCoreAsync(false, cancellationToken);

    private async Task<JsonElement> ReceiveCoreAsync(bool keepRefusals, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        if (pending.TryDequeue(out var queued))
        {
            pendingBytes -= queued.Bytes;
            try
            {
                var frame = queued.Doc.RootElement.Clone();
                return ParseFrame(frame);
            }
            finally
            {
                queued.Doc.Dispose();
            }
        }
        using var deadline = Deadline(cancellationToken);
        try
        {
            var data = await ReadMessageAsync(deadline.Token).ConfigureAwait(false);
            return ParseMessage(data);
        }
        catch (BrokerException) when (keepRefusals)
        {
            throw;
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    private async Task<JsonElement> RequestAsync(Dictionary<string, object> request, string expected,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        using var deadline = Deadline(cancellationToken);
        string rid = (++sequence).ToString(System.Globalization.CultureInfo.InvariantCulture);
        request["rid"] = rid;
        var wire = JsonSerializer.SerializeToUtf8Bytes(request);
        try
        {
            await socket.SendAsync(wire.AsMemory(), WebSocketMessageType.Text, true, deadline.Token)
                .ConfigureAwait(false);
            while (true)
            {
                var data = await ReadMessageAsync(deadline.Token).ConfigureAwait(false);
                var doc = JsonDocument.Parse(data);
                var frame = ParseFrame(doc.RootElement);
                if (frame.TryGetProperty("rid", out var id) && id.GetString() == rid
                    && frame.GetProperty("op").GetString() == expected)
                {
                    var reply = frame.Clone();
                    doc.Dispose();
                    return reply;
                }
                if (pending.Count >= 1024 || pendingBytes + data.Length > 4 * 1024 * 1024)
                {
                    doc.Dispose();
                    throw new IOException("Volts inbox full, resubscribe for a fresh snapshot");
                }
                EnqueueDelivery(doc, data.Length);
            }
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    private void EnqueueDelivery(JsonDocument doc, int bytes)
    {
        pending.Enqueue((doc, bytes));
        pendingBytes += bytes;
    }

    private CancellationTokenSource Deadline(CancellationToken cancellationToken)
    {
        var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(timeout);
        return deadline;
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

    private static JsonElement ParseMessage(byte[] data)
    {
        using var doc = JsonDocument.Parse(data);
        var frame = doc.RootElement;
        if (frame.ValueKind != JsonValueKind.Object || !frame.TryGetProperty("op", out var op)
            || op.ValueKind != JsonValueKind.String)
            throw new InvalidDataException("Missing Volts operation");
        if (op.GetString() == "ERROR") throw new BrokerException(frame.Clone());
        return frame.Clone();
    }

    internal static JsonElement ParseFrame(JsonElement frame)
    {
        if (frame.ValueKind != JsonValueKind.Object || !frame.TryGetProperty("op", out var op)
            || op.ValueKind != JsonValueKind.String)
            throw new InvalidDataException("Missing Volts operation");
        if (op.GetString() == "ERROR") throw new BrokerException(frame.Clone());
        return frame;
    }

    public void Dispose()
    {
        if (!disposed)
        {
            disposed = true;
            while (pending.TryDequeue(out var queued)) queued.Doc.Dispose();
            pendingBytes = 0;
            socket.Dispose();
        }
    }
}

/// <summary>The broker returned an ERROR while the session was reading.</summary>
public sealed class BrokerException(JsonElement frame)
    : IOException($"Broker error {(frame.TryGetProperty("code", out var code) ? code.ToString() : "unknown")}")
{
    /// <summary>The refusal, including the broker code and request context.</summary>
    public JsonElement Frame { get; } = frame;
}