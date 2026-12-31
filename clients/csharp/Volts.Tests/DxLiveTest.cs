using Volts;
using System.Net;
using System.Net.Sockets;

internal static class DxLiveTest
{
    private sealed record Order(int qty);
    public static async Task Main(string[] args)
    {
        if (WireNumbers.UInt64("18446744073709551615") != ulong.MaxValue ||
            WireNumbers.FixedDecimal("9007199254740993.10", 18, 2) != 9007199254740993.10m ||
            WireNumbers.FixedDecimal("-0.08", 2, 2) != -0.08m) throw new Exception("Precision");
        foreach (var bad in new[] { "10.1", "1.234", "-0.00", "100.00", "01.00", "1E-2" })
        {
            try { WireNumbers.FixedDecimal(bad, 4, 2); throw new Exception("Invalid decimal admitted"); }
            catch (InvalidDataException) { }
        }
        var endpoint = new Uri(args[0]);
        using var initial = await VoltsSession.ConnectDxAsync(endpoint, TimeSpan.FromSeconds(5));
        var saved = (await initial.Topic<Order>("orders").GetAsync("A")).Cut;
        // A bound, non-listening loopback port makes a deterministic failed dial.
        using var offline = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        offline.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        var down = new UriBuilder(endpoint) { Port = ((IPEndPoint)offline.LocalEndPoint!).Port }.Uri;
        using var session = await initial.ReconnectDxAsync(new[] { down, endpoint });
        var orders = session.Topic<Order>("orders");
        var first = await orders.GetAsync("A", saved);
        var stopped = new CancellationToken(true);
        try { await orders.GetAsync("B", cancel: stopped); throw new Exception("Expected cancelled read"); }
        catch (OperationCanceledException) { }
        using var stop = new CancellationTokenSource();
        await using (var pages = orders.PagesAsync(new {}, pageSize: 1, cancel: stop.Token).GetAsyncEnumerator())
        {
            if (!await pages.MoveNextAsync()) throw new Exception("Expected a first page");
            stop.Cancel();
            try { await pages.MoveNextAsync(); throw new Exception("Expected cancelled cursor"); }
            catch (OperationCanceledException) { }
        }
        if ((await orders.GetAsync("A", saved)).Cut != first.Cut) throw new Exception("Cursor cleanup");
        if (first.Value?.Data.qty != 100) throw new Exception("Wrong order");
        var many = await orders.GetManyAsync(new[]{"C","absent","C"});
        if (many.Value[0] != many.Value[2] || many.Value[1] != null) throw new Exception("Batch");
        if ((await orders.CountAsync()).Value != 3) throw new Exception("Count");
        var rows = 0;
        await foreach (var page in orders.PagesAsync(new {}, pageSize: 2)){
            rows += page.Value.Count;
        }
        if (rows != 3) throw new Exception("Paging");
        if ((await orders.DescribeAsync()).GetProperty("topic").GetString() != "orders") throw new Exception("Description");
    }
}
