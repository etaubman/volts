using System.Text.Json;
using Volts;

using var client = await VoltsSession.ConnectStreamsAsync(new Uri(args[0]), TimeSpan.FromSeconds(5));
var receipt = await client.PublishAsync("orders", "A", new { qty = 1 });
Console.WriteLine(receipt);
await client.SendFrameAsync(JsonSerializer.SerializeToElement(new
{
    op = "SUBSCRIBE_VIEWPORT", rid = "top", subId = "desk", topic = "orders",
    sort = new { field = "/qty", dir = "desc" }, limit = 1
}));
while (true)
{
    var frame = await client.ReceiveFrameAsync();
    var op = frame.GetProperty("op").GetString();
    if (op == "VIEWPORT_ROWS") Console.WriteLine(frame.GetProperty("rows"));
    if (op == "VIEWPORT_END") break;
}
