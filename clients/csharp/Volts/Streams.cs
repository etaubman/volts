using System.Net.WebSockets;
using System.Text.Json;

namespace Volts;

public sealed partial class VoltsSession
{
    /// <summary>Require changefeed version 1 on a fresh session.</summary>
    public static Task<VoltsSession> ConnectStreamsAsync(Uri uri, TimeSpan timeout,
        string? token = null, CancellationToken cancellationToken = default) =>
        ConnectAsync(uri, timeout, token, cancellationToken, 1, 0, streams: true);

    /// <summary>Send a command with a caller-owned rid. Drain replies with ReceiveFrameAsync.</summary>
    public async Task SendFrameAsync(JsonElement frame, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        if (!frame.TryGetProperty("rid", out var rid) || string.IsNullOrEmpty(rid.GetString()))
            throw new ArgumentException("Missing rid", nameof(frame));
        var bytes = JsonSerializer.SerializeToUtf8Bytes(frame);
        using var deadline = Deadline(cancellationToken);
        try
        {
            await socket.SendAsync(bytes.AsMemory(), WebSocketMessageType.Text, true, deadline.Token)
                .ConfigureAwait(false);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    /// <summary>A broker refusal throws BrokerException without discarding later batch outcomes.</summary>
    public Task<JsonElement> ReceiveFrameAsync(CancellationToken cancellationToken = default) =>
        ReceiveCoreAsync(true, cancellationToken);
}
