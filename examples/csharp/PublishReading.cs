using Volts;

var uri = new Uri(Environment.GetEnvironmentVariable("VOLTS_WS_URL") ?? "ws://127.0.0.1:9000/v1/ws");
using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
var token = deadline.Token;
using var session = await VoltsSession.ConnectAsync(uri, TimeSpan.FromSeconds(10), cancellationToken: token);
var key = $"sensor-a-{Guid.NewGuid()}";
var first = await session.PublishAsync("config", key, new { sensor = "sensor-a", revision = 7120 }, token);
var next = await session.PublishAsync("config", key, new { sensor = "sensor-a", revision = 7125 }, token);

// Other publishers may commit between these two writes.
var before = ulong.Parse(first.GetProperty("offset").GetString()!);
var after = ulong.Parse(next.GetProperty("offset").GetString()!);
if (after <= before) throw new InvalidDataException("Offset did not advance");
Console.WriteLine($"{key} revision 7120 -> 7125, ACK offsets {before} -> {after}");
