using System;
using System.IO;
using System.Text;

/** Starter flux.bin.v1 golden-frame conformance (R6.3). */
public static class WireConformance
{
    public static int Main(string[] args)
    {
        var path = Path.Combine("fixtures", "binary", "golden-welcome.bin");
        var frame = File.ReadAllBytes(path);
        if (frame.Length < 44) throw new InvalidOperationException("frame too short");
        int total = ReadBe32(frame, 0);
        if (total != frame.Length) throw new InvalidOperationException("length mismatch");
        if (frame[4] != 1 || frame[5] != 2) throw new InvalidOperationException("header mismatch");
        var payload = Encoding.UTF8.GetString(frame, 44, total - 44);
        if (!payload.Contains("\"WELCOME\"")) throw new InvalidOperationException("missing WELCOME");
        Console.WriteLine($"csharp_wire_conformance_ok bytes={frame.Length}");
        return 0;
    }

    static int ReadBe32(byte[] b, int o) =>
        (b[o] << 24) | (b[o + 1] << 16) | (b[o + 2] << 8) | b[o + 3];
}