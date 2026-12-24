using System.Net;
using System.Net.WebSockets;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using Volts;

internal static partial class Program
{
    // The test host uses only the ASP.NET Core shared framework included in the .NET SDK.
    static async Task Loopback()
    {
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0));
        await using var app = builder.Build();
        app.UseWebSockets();
        app.Run(async context =>
        {
            var path = context.Request.Path;
            var token = context.RequestAborted;
            using var socket = await context.WebSockets.AcceptWebSocketAsync(
                path == "/no-protocol" ? null : "flux.json.v1");
            if (path == "/no-protocol") return;
            var buffer = new byte[4096];
            var count = 0;
            ValueWebSocketReceiveResult part;
            do
            {
                part = await socket.ReceiveAsync(buffer.AsMemory(count), token);
                Check(part.MessageType == WebSocketMessageType.Text);
                count += part.Count;
                Check(count < buffer.Length || part.EndOfMessage);
            } while (!part.EndOfMessage);
            var hello = JsonSerializer.Deserialize<JsonElement>(buffer.AsSpan(0, count));
            object? version = path.Value switch
            {
                "/wrong-version" => 2,
                "/missing-version" => null,
                "/string-version" => "1",
                "/fractional-version" => 1.5,
                _ => 1
            };
            var welcome = new Dictionary<string, object>
            {
                ["op"] = "WELCOME", ["rid"] = hello.GetProperty("rid"), ["hello"] = hello
            };
            if (version != null) welcome["version"] = version;
            var reply = JsonSerializer.SerializeToUtf8Bytes(welcome);
            await socket.SendAsync(reply.AsMemory(0, 7), WebSocketMessageType.Text, false, token);
            await socket.SendAsync(reply.AsMemory(7), WebSocketMessageType.Text, true, token);
            await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "done", token);
        });
        await app.StartAsync();
        try
        {
            Uri Address(string path) => new UriBuilder(app.Urls.Single()) { Scheme = "ws", Path = path }.Uri;
            foreach (var token in new string?[] { "demo-token", null })
            {
                using var session = await VoltsSession.ConnectAsync(Address("/v1/ws"), Timeout, token);
                var hello = session.Welcome.GetProperty("hello");
                Check(hello.GetProperty("op").GetString() == "HELLO");
                Check(hello.GetProperty("client").GetString() == "volts-csharp");
                Check(hello.GetProperty("versions")[0].GetInt32() == 1);
                if (token == null) Check(!hello.TryGetProperty("token", out _));
                else Check(hello.GetProperty("token").GetString() == token);
                await Fails<EndOfStreamException>(() => session.ReceiveAsync());
            }
            await Fails<ArgumentOutOfRangeException>(() => VoltsSession.ConnectAsync(Address("/v1/ws"), TimeSpan.Zero));
            foreach (var path in new[] { "/wrong-version", "/no-protocol", "/missing-version",
                "/string-version", "/fractional-version" })
                await Fails<InvalidDataException>(() => VoltsSession.ConnectAsync(Address(path), Timeout));
        }
        finally { await app.StopAsync(); }
    }
}
