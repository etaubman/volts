using Volts;

var uri = new Uri(Environment.GetEnvironmentVariable("VOLTS_WS_URL") ?? "ws://127.0.0.1:9000/v1/ws");
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
var token = deadline.Token;
using var session = await VoltsSession.ConnectAsync(uri, TimeSpan.FromSeconds(10), cancellationToken: token);
var key = $"CS-{Guid.NewGuid()}";
var where = $"/key = '{key}' AND /status = 'ONLINE'";
await session.SubscribeAsync("open", "sensors", where, token);
var entry = await session.PublishAsync("sensors", key, new { status = "ONLINE" }, token);
bool visible = false;
while (true)
{
    var frame = await session.ReceiveAsync(token);
    if (!frame.TryGetProperty("sid", out var sid) || sid.GetString() != "open") continue;
    var op = frame.GetProperty("op").GetString();
    if (op is "GAP" or "END") throw new InvalidDataException(frame.ToString());
    if (op is not ("UPSERT" or "REMOVE")) continue;
    if (frame.GetProperty("key").GetString() != key) throw new InvalidDataException(frame.ToString());
    if (!visible && op == "UPSERT" && frame.GetProperty("version").GetString() == entry.GetProperty("offset").GetString())
    {
        visible = true;
        await session.PublishAsync("sensors", key, new { status = "OFFLINE" }, token);
    }
    else if (visible && op == "REMOVE" && frame.GetProperty("reason").GetString() == "FILTER_EXIT")
    {
        Console.WriteLine($"{key} went offline, removed from the online sensors view");
        break;
    }
    else throw new InvalidDataException(frame.ToString());
}
