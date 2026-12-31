using Volts;

var uri = new Uri(Environment.GetEnvironmentVariable("VOLTS_WS_URL") ?? "ws://127.0.0.1:9000/v1/ws");
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
var token = deadline.Token;
using var session = await VoltsSession.ConnectAsync(uri, TimeSpan.FromSeconds(10), cancellationToken: token);
var batch = Guid.NewGuid().ToString();
var expected = new HashSet<string>();
for (int i = 1; i <= 3; i++)
{
    var key = $"{batch}-{i}";
    var status = i == 2 ? "OFFLINE" : "ONLINE";
    await session.PublishAsync("sensors", key, new { batch, status }, token);
    if (status == "ONLINE") expected.Add(key);
}

var where = $"/batch = '{batch}' AND /status = 'ONLINE'";
await session.SubscribeAsync("site", "sensors", where, token);
while (true)
{
    var frame = await session.ReceiveAsync(token);
    if (!frame.TryGetProperty("sid", out var sid) || sid.GetString() != "site") continue;
    var op = frame.GetProperty("op").GetString();
    if (op is "GAP" or "END") throw new InvalidDataException(frame.ToString());
    if (op == "SNAPSHOT_END") break;
    if (op != "ROWS") continue;
    foreach (var row in frame.GetProperty("rows").EnumerateArray())
    {
        var key = row.GetProperty("key").GetString()!;
        if (!expected.Remove(key)) throw new InvalidDataException($"Unexpected key {key}");
        Console.WriteLine($"Online sensor {key}");
    }
}
if (expected.Count != 0) throw new InvalidDataException($"Missing sensors {string.Join(", ", expected)}");
