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
        Validate(frame);
        Console.WriteLine($"csharp_wire_conformance_ok bytes={frame.Length}");
        return 0;
    }

    internal static void Validate(byte[] frame)
    {
        var decoded = new BinaryWire.Frame();
        if (BinaryWire.DecodeExact(frame, decoded) is not null)
            throw new InvalidOperationException("wire validation failed");
    }
}
