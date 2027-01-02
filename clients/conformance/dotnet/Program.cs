using System.Text.Json;
using Volts;

try
{
    using var client = await VoltsSession.ConnectStreamsAsync(new Uri(args[0]),
        TimeSpan.FromSeconds(8), args[1] == "" ? null : args[1]);
    Console.WriteLine(client.Welcome.GetRawText());
    while (Console.ReadLine() is { } line)
    {
        if (line.Length != 0)
            await client.SendFrameAsync(JsonSerializer.Deserialize<JsonElement>(line));
        try
        {
            Console.WriteLine((await client.ReceiveFrameAsync()).GetRawText());
        }
        catch (BrokerException error)
        {
            Console.WriteLine(error.Frame.GetRawText());
        }
    }
}
catch (BrokerException error)
{
    Console.WriteLine(error.Frame.GetRawText());
}
