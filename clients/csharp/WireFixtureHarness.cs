using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;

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
            if (meta.TryGetProperty("frameDetails", out var details))
            {
                int offset = 0;
                foreach (var fd in details.EnumerateArray())
                {
                    var chunk = data.AsSpan(offset).ToArray();
                    var frame = new BinaryWire.Frame();
                    if (BinaryWire.Decode(chunk, frame) is not true) throw new Exception($"{id} frame");
                    if (BinaryWire.ValidatePayload(frame) is not null) throw new Exception($"{id} payload");
                    AssertFrame(fd, frame);
                    offset += frame.Consumed;
                }
                if (offset != data.Length) throw new Exception($"{id} concat length");
            }
            else if (expect == "complete")
            {
                var frame = new BinaryWire.Frame();
                if (BinaryWire.DecodeExact(data, frame) is not null)
                    throw new Exception($"{id} expected complete");
                AssertFrame(meta, frame);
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

    static void AssertFrame(JsonElement meta, BinaryWire.Frame frame)
    {
        if (meta.TryGetProperty("header", out var h))
        {
            if (h.GetProperty("command").GetInt32() != frame.Command) throw new Exception("command");
            if (h.GetProperty("flags").GetInt32() != frame.Flags) throw new Exception("flags");
            if (h.GetProperty("topicHandle").GetUInt32() != frame.TopicHandle) throw new Exception("topicHandle");
            if (h.GetProperty("subHandle").GetUInt32() != frame.SubHandle) throw new Exception("subHandle");
            if (ulong.Parse(h.GetProperty("ingestNs").GetString()!) != frame.IngestNs) throw new Exception("ingestNs");
            if (ulong.Parse(h.GetProperty("correlation").GetString()!) != frame.Correlation) throw new Exception("correlation");
            if (ulong.Parse(h.GetProperty("sourceOffset").GetString()!) != frame.SourceOffset) throw new Exception("sourceOffset");
        }
        if (meta.TryGetProperty("extensions", out var ex))
        {
            int i = 0;
            foreach (var e in ex.EnumerateArray())
            {
                if (e.GetProperty("type").GetInt32() != frame.Extensions[i].Type) throw new Exception("ext type");
                string hex = e.GetProperty("valueHex").GetString()!;
                var want = Convert.FromHexString(hex);
                if (!want.AsSpan().SequenceEqual(frame.Extensions[i].Value)) throw new Exception("ext value");
                i++;
            }
            if (i != frame.Extensions.Count) throw new Exception("ext count");
        }
        if (meta.TryGetProperty("payload", out var expected))
        {
            var actual = StrictWireJson.ParseTopObject(frame.Payload);
            if (!JsonElementsEqual(expected, actual)) throw new Exception("payload mismatch");
        }
    }

    static bool JsonElementsEqual(JsonElement a, JsonElement b)
    {
        if (a.ValueKind != b.ValueKind) return false;
        return a.ValueKind switch
        {
            JsonValueKind.Object => ObjectsEqual(a, b),
            JsonValueKind.Array => ArraysEqual(a, b),
            JsonValueKind.String => a.GetString() == b.GetString(),
            JsonValueKind.Number => a.GetRawText() == b.GetRawText(),
            JsonValueKind.True or JsonValueKind.False => a.GetBoolean() == b.GetBoolean(),
            JsonValueKind.Null => true,
            _ => false,
        };
    }

    static bool ObjectsEqual(JsonElement a, JsonElement b)
    {
        var seen = new HashSet<string>();
        foreach (var prop in b.EnumerateObject())
        {
            if (!seen.Add(prop.Name)) return false;
            if (!a.TryGetProperty(prop.Name, out var av)) return false;
            if (!JsonElementsEqual(av, prop.Value)) return false;
        }
        int ac = 0;
        foreach (var prop in a.EnumerateObject())
        {
            ac++;
            if (!b.TryGetProperty(prop.Name, out _)) return false;
        }
        return seen.Count == ac;
    }

    static bool ArraysEqual(JsonElement a, JsonElement b)
    {
        var ae = a.EnumerateArray();
        var be = b.EnumerateArray();
        while (ae.MoveNext())
        {
            if (!be.MoveNext() || !JsonElementsEqual(ae.Current, be.Current)) return false;
        }
        return !be.MoveNext();
    }
}