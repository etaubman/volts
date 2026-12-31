using Volts;

static class CsharpSnippets
{
    public static async Task Snippets(VoltsSession session)
    {
        await session.PublishAsync("sensors", "S-1048", new { status = "ONLINE", value = "0" });
        await session.SubscribeAsync("online", "sensors", "/status = 'ONLINE'");
        await session.UnsubscribeAsync("online", 1);
        await session.ReceiveAsync();
    }
}
