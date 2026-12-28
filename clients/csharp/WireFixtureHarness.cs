using System;
using System.IO;
using System.Text.Json;

/** Runs clients/fixtures catalog against {@link BinaryWire}. */
public static class WireFixtureHarness
{
    public static int Run()
    {
        var catalog = JsonDocument.Parse(File.ReadAllText("clients/fixtures/catalog.json"));
        int passed = 0;
        foreach (var meta in catalog.RootElement.GetProperty("cases").EnumerateArray())
        {
            string id = meta.GetProperty("id").GetString()!;
            string file = meta.GetProperty("file").GetString()!;
            byte[] data = File.ReadAllBytes(Path.Combine("clients/fixtures", file));
            string expect = meta.GetProperty("expect").GetString()!;
            if (meta.TryGetProperty("frames", out var frames) && frames.GetInt32() == 2)
            {
                var first = new BinaryWire.Frame();
                if (BinaryWire.Decode(data, first) is not true) throw new Exception($"concat first {id}");
                if (BinaryWire.ValidatePayload(first) is not null) throw new Exception($"concat first payload {id}");
                var tail = data.AsSpan(first.Consumed).ToArray();
                var second = new BinaryWire.Frame();
                if (BinaryWire.Decode(tail, second) is not true) throw new Exception($"concat second {id}");
                if (BinaryWire.ValidatePayload(second) is not null || second.Consumed != tail.Length)
                    throw new Exception($"concat second end {id}");
            }
            else if (expect == "complete")
            {
                var frame = new BinaryWire.Frame();
                if (BinaryWire.DecodeExact(data, frame) is not null)
                    throw new Exception($"{id} expected complete");
            }
            else
            {
                var frame = new BinaryWire.Frame();
                var err = BinaryWire.DecodeExact(data, frame);
                string code = meta.GetProperty("code").GetString()!;
                if (err is null || BinaryWire.ErrorName(err.Value) != code)
                    throw new Exception($"{id} expected {code} got {err}");
            }
            passed++;
        }
        Console.WriteLine($"csharp_wire_fixture_tests_ok passed={passed}");
        return passed;
    }
}