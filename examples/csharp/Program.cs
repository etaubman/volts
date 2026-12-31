using Volts;

static object Reading(string value) => new { sensor = "sensor-a", site = "hall-a", status = "ONLINE", value };

var uri = new Uri(Environment.GetEnvironmentVariable("VOLTS_WS_URL") ?? "ws://127.0.0.1:9000/v1/ws");
var key = $"CS-{Guid.NewGuid()}";
var sid = $"sensors-{key}";
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
var token = deadline.Token;
using var session = await VoltsSession.ConnectAsync(uri, TimeSpan.FromSeconds(10), cancellationToken: token);
var seed = await session.PublishAsync("sensors", key, Reading("0"), token);
var subscription = await session.SubscribeAsync(sid, "sensors", $"/key = '{key}'", token);
int rows = 0;
while (true)
{
    var frame = await session.ReceiveAsync(token);
    if (!frame.TryGetProperty("sid", out var id) || id.GetString() != sid) continue;
    var op = frame.GetProperty("op").GetString();
    if (op is "GAP" or "END") throw new InvalidDataException(frame.ToString());
    if (op == "SNAPSHOT_END") break;
    if (op != "ROWS") continue;
    foreach (var row in frame.GetProperty("rows").EnumerateArray())
    {
        if (row.GetProperty("key").GetString() != key
            || row.GetProperty("version").GetString() != seed.GetProperty("offset").GetString())
            throw new InvalidDataException($"Unexpected snapshot row {row}");
        rows++;
    }
}
if (rows != 1) throw new InvalidDataException($"Expected one snapshot row, got {rows}");
Console.WriteLine($"Snapshot {key} online");

var ack = await session.PublishAsync("sensors", key, Reading("25"), token);
var offset = ack.GetProperty("offset").GetString();
while (true)
{
    var frame = await session.ReceiveAsync(token);
    if (!frame.TryGetProperty("sid", out var id) || id.GetString() != sid) continue;
    var op = frame.GetProperty("op").GetString();
    if (op is "GAP" or "END") throw new InvalidDataException(frame.ToString());
    if (op != "UPSERT") continue;
    if (frame.GetProperty("key").GetString() != key
        || frame.GetProperty("version").GetString() != offset
        || frame.GetProperty("data").GetProperty("value").ToString() != "25")
        throw new InvalidDataException($"Unexpected live reading {frame}");
    Console.WriteLine($"Live {key} value 25 ACK {offset}");
    break;
}
await session.UnsubscribeAsync(sid, subscription.GetProperty("epoch").GetUInt32(), token);
