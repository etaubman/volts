using System.Net.WebSockets;
using System.Text.Json;

namespace Volts;

/// <summary>A single-caller flux.json.v1 session. Await each operation before starting the next.</summary>
public sealed class VoltsSession : IDisposable
{
    private const string Protocol = "flux.json.v1";
    private readonly WebSocket socket;
    private readonly TimeSpan timeout;
    private readonly Queue<byte[]> pending = new();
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
        string? token = null, CancellationToken cancellationToken = default)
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
            if (token != null) hello["token"] = token;
            session.Welcome = await session.RequestAsync(hello, "WELCOME", deadline.Token).ConfigureAwait(false);
            if (!session.Welcome.TryGetProperty("version", out var version)
                || version.ValueKind != JsonValueKind.Number || !version.TryGetInt32(out var major) || major != 1)
                throw new InvalidDataException("Expected Volts version 1");
            return session;
        }
        catch
        {
            session.Dispose();
            throw;
        }
    }

    /// <summary>Return ACCEPTED. Read the snapshot and subsequent updates with ReceiveAsync.</summary>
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

    /// <summary>Read the oldest frame, including updates that arrived before a request's ACK.</summary>
    public async Task<JsonElement> ReceiveAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        if (pending.TryDequeue(out var data))
        {
            pendingBytes -= data.Length;
            return Parse(data);
        }
        using var deadline = Deadline(cancellationToken);
        try
        {
            return Parse(await ReadAsync(deadline.Token).ConfigureAwait(false));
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
                var data = await ReadAsync(deadline.Token).ConfigureAwait(false);
                var frame = Parse(data);
                if (frame.TryGetProperty("rid", out var id) && id.GetString() == rid
                    && frame.GetProperty("op").GetString() == expected) return frame;
                if (pending.Count >= 1024 || pendingBytes + data.Length > 4 * 1024 * 1024)
                    throw new IOException("Volts inbox full, resubscribe for a fresh snapshot");
                pending.Enqueue(data);
                pendingBytes += data.Length;
            }
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    private CancellationTokenSource Deadline(CancellationToken cancellationToken)
    {
        var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(timeout);
        return deadline;
    }

    private async Task<byte[]> ReadAsync(CancellationToken cancellationToken)
    {
        using var message = new MemoryStream();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var part = await socket.ReceiveAsync(buffer.AsMemory(), cancellationToken).ConfigureAwait(false);
            if (part.MessageType == WebSocketMessageType.Close)
                throw new EndOfStreamException($"WebSocket closed ({socket.CloseStatus})");
            if (part.MessageType != WebSocketMessageType.Text)
                throw new InvalidDataException("Expected a text message");
            if (message.Length + part.Count > 1_048_576)
                throw new InvalidDataException("Volts message exceeds size limit");
            message.Write(buffer, 0, part.Count);
            if (part.EndOfMessage) return message.ToArray();
        }
    }

    private static JsonElement Parse(byte[] data)
    {
        var frame = JsonSerializer.Deserialize<JsonElement>(data);
        if (frame.ValueKind != JsonValueKind.Object || !frame.TryGetProperty("op", out var op)
            || op.ValueKind != JsonValueKind.String)
            throw new InvalidDataException("Missing Volts operation");
        if (op.GetString() == "ERROR") throw new BrokerException(frame);
        return frame;
    }

    public void Dispose()
    {
        if (!disposed)
        {
            disposed = true;
            socket.Dispose();
        }
    }
}

public sealed class BrokerException(JsonElement frame)
    : IOException($"Broker error {(frame.TryGetProperty("code", out var code) ? code.ToString() : "unknown")}")
{
    public JsonElement Frame { get; } = frame;
}
