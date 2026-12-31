using Volts;

var uri = new Uri(Environment.GetEnvironmentVariable("VOLTS_WS_URL") ?? "ws://127.0.0.1:9000/v1/ws");
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
var token = deadline.Token;
using var session = await VoltsSession.ConnectAsync(uri, TimeSpan.FromSeconds(10), cancellationToken: token);
var key = $"CS-{Guid.NewGuid()}";
var where = $"/key = '{key}'";
var panel = await session.SubscribeAsync("panel", "sensors", where, token);
await session.SubscribeAsync("audit", "sensors", where, token);

// Stop only the panel, using the epoch returned in ACCEPTED.
await session.UnsubscribeAsync("panel", panel.GetProperty("epoch").GetUInt32(), token);
var ack = await session.PublishAsync("sensors", key, new { status = "ONLINE" }, token);
while (true)
{
    var frame = await session.ReceiveAsync(token);
    var op = frame.GetProperty("op").GetString();
    if (op == "GAP") throw new InvalidDataException(frame.ToString());
    if (op != "UPSERT") continue;
    if (frame.GetProperty("sid").GetString() != "audit"
        || frame.GetProperty("key").GetString() != key
        || frame.GetProperty("version").GetString() != ack.GetProperty("offset").GetString())
        throw new InvalidDataException(frame.ToString());
    Console.WriteLine($"Panel stopped, audit received {key}");
    break;
}
