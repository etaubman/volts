using System;
using System.Text;
using System.Text.Json;
using Volts.Generated;

Console.InputEncoding = Console.OutputEncoding = new UTF8Encoding(false);
if (TopicRecord.TopicName != "desk.orders" || TopicRecord.Version != "1.0.0")
    throw new Exception("binding");
while (Console.ReadLine() is string line) {
    try {
        using var document = JsonDocument.Parse(line);
        var value = TopicRecord.Decode(document.RootElement,"A");
        Console.WriteLine(JsonSerializer.Serialize(value));
    } catch (JsonException) {
        Console.WriteLine("null");
    }
}
