using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;

public static class BinaryWire
{
    public const int HeaderLen = 40;
    public const int Major = 1;
    public const int MaxPayloadBytes = 262_144;

    private static ErrorCode s_lastWireError = ErrorCode.InvalidLength;

    public enum ErrorCode
    {
        TooShort,
        InvalidLength,
        UnsupportedVersion,
        UnknownCommand,
        TrailingBytes,
        InvalidUtf8,
        InvalidJson,
        OpMismatch,
        FieldRequired,
        FieldBoundary
    }

    public sealed class ExtensionField
    {
        public ushort Type;
        public byte[] Value = Array.Empty<byte>();
    }

    public sealed class Frame
    {
        public byte Major;
        public ushort Flags;
        public uint TopicHandle;
        public uint SubHandle;
        public ulong SourceOffset;
        public ulong IngestNs;
        public ulong Correlation;
        public int Command;
        public int Consumed;
        public List<ExtensionField> Extensions { get; } = new();
        public byte[] Payload = Array.Empty<byte>();
    }

    public static ErrorCode? DecodeExact(ReadOnlySpan<byte> buffer, Frame frame)
    {
        if (buffer.Length < HeaderLen) return ErrorCode.TooShort;
        long total = BinaryPrimitives.ReadUInt32BigEndian(buffer);
        if (total < HeaderLen) return ErrorCode.InvalidLength;
        if (buffer.Length < total) return ErrorCode.TooShort;
        if (buffer.Length > total) return ErrorCode.TrailingBytes;
        if (buffer[4] != Major) return ErrorCode.UnsupportedVersion;
        if (!KnownCommand(buffer[5])) return ErrorCode.UnknownCommand;
        if (Decode(buffer, frame) is not true) return s_lastWireError;
        return ValidatePayload(frame);
    }

    public static bool? Decode(ReadOnlySpan<byte> buffer, Frame frame)
    {
        frame.Extensions.Clear();
        if (buffer.Length < HeaderLen) return null;
        long total = BinaryPrimitives.ReadUInt32BigEndian(buffer);
        if (total < HeaderLen)
        {
            s_lastWireError = ErrorCode.InvalidLength;
            return false;
        }
        if (buffer.Length < total) return null;
        frame.Major = buffer[4];
        if (frame.Major != Major)
        {
            s_lastWireError = ErrorCode.UnsupportedVersion;
            return false;
        }
        frame.Command = buffer[5];
        if (!KnownCommand((byte)frame.Command))
        {
            s_lastWireError = ErrorCode.UnknownCommand;
            return false;
        }
        frame.Flags = BinaryPrimitives.ReadUInt16BigEndian(buffer.Slice(6, 2));
        frame.TopicHandle = BinaryPrimitives.ReadUInt32BigEndian(buffer.Slice(8, 4));
        frame.SubHandle = BinaryPrimitives.ReadUInt32BigEndian(buffer.Slice(12, 4));
        frame.SourceOffset = BinaryPrimitives.ReadUInt64BigEndian(buffer.Slice(16, 8));
        frame.IngestNs = BinaryPrimitives.ReadUInt64BigEndian(buffer.Slice(24, 8));
        frame.Correlation = BinaryPrimitives.ReadUInt64BigEndian(buffer.Slice(32, 8));
        int pos = HeaderLen;
        if (pos + 4 > total)
        {
            s_lastWireError = ErrorCode.TooShort;
            return false;
        }
        long extTotal = BinaryPrimitives.ReadUInt32BigEndian(buffer.Slice(pos, 4));
        pos += 4;
        if (pos + extTotal > total)
        {
            s_lastWireError = ErrorCode.InvalidLength;
            return false;
        }
        int extEnd = pos + (int)extTotal;
        while (pos < extEnd)
        {
            if (pos + 4 > extEnd)
            {
                s_lastWireError = ErrorCode.TooShort;
                return false;
            }
            ushort ty = BinaryPrimitives.ReadUInt16BigEndian(buffer.Slice(pos, 2));
            ushort vlen = BinaryPrimitives.ReadUInt16BigEndian(buffer.Slice(pos + 2, 2));
            pos += 4;
            if (pos + vlen > extEnd)
            {
                s_lastWireError = ErrorCode.TooShort;
                return false;
            }
            frame.Extensions.Add(new ExtensionField
            {
                Type = ty,
                Value = buffer.Slice(pos, vlen).ToArray()
            });
            pos += vlen;
        }
        frame.Payload = buffer.Slice(pos, (int)total - pos).ToArray();
        frame.Consumed = (int)total;
        return true;
    }

    public static ErrorCode? ValidatePayload(Frame frame)
    {
        if (frame.Payload.Length > MaxPayloadBytes) return ErrorCode.FieldBoundary;
        if (!Utf8Rfc3629Valid(frame.Payload)) return ErrorCode.InvalidUtf8;
        JsonElement root;
        try
        {
            root = StrictWireJson.ParseTopObject(frame.Payload);
        }
        catch (JsonException)
        {
            return ErrorCode.InvalidJson;
        }
        if (!root.TryGetProperty("op", out var opEl) || opEl.ValueKind != JsonValueKind.String)
            return ErrorCode.InvalidJson;
        string? op = opEl.GetString();
        string? expected = CommandOp(frame.Command);
        if (expected == null || expected != op) return ErrorCode.OpMismatch;
        return frame.Command switch
        {
            1 => ValidateHello(root),
            2 => ValidateWelcome(root),
            10 => ValidatePublish(root),
            11 => ValidateAck(root),
            20 => ValidateRows(root),
            127 => ValidateError(root),
            _ => null
        };
    }

    static ErrorCode? ValidateHello(JsonElement o)
    {
        if (!o.TryGetProperty("rid", out var rid) || rid.ValueKind != JsonValueKind.String)
            return o.TryGetProperty("rid", out _) ? ErrorCode.InvalidJson : ErrorCode.FieldRequired;
        if (rid.GetString()!.Length == 0) return ErrorCode.FieldBoundary;
        if (!o.TryGetProperty("versions", out var v) || v.ValueKind != JsonValueKind.Array)
            return ErrorCode.FieldRequired;
        return null;
    }

    static ErrorCode? ValidateWelcome(JsonElement o)
    {
        if (!o.TryGetProperty("version", out var ver) || ver.ValueKind != JsonValueKind.Number)
            return o.TryGetProperty("version", out _) ? ErrorCode.InvalidJson : ErrorCode.FieldRequired;
        if (!o.TryGetProperty("sessionId", out var sid) || sid.ValueKind != JsonValueKind.String)
            return ErrorCode.FieldRequired;
        if (string.IsNullOrEmpty(sid.GetString())) return ErrorCode.FieldBoundary;
        return null;
    }

    static ErrorCode? ValidatePublish(JsonElement o)
    {
        if (!o.TryGetProperty("rid", out var rid))
            return ErrorCode.FieldRequired;
        if (rid.ValueKind != JsonValueKind.String)
            return ErrorCode.InvalidJson;
        if (rid.GetString()!.Length == 0) return ErrorCode.FieldBoundary;
        if (!o.TryGetProperty("topic", out var topic))
            return ErrorCode.FieldRequired;
        if (topic.ValueKind != JsonValueKind.String)
            return ErrorCode.InvalidJson;
        string? t = topic.GetString();
        if (t!.Length == 0) return ErrorCode.FieldBoundary;
        if (t.Length > 256) return ErrorCode.FieldBoundary;
        if (!o.TryGetProperty("key", out var key) || key.ValueKind != JsonValueKind.String)
            return ErrorCode.FieldRequired;
        if (!o.TryGetProperty("data", out var data) || data.ValueKind != JsonValueKind.Object)
            return ErrorCode.FieldRequired;
        return null;
    }

    static ErrorCode? ValidateAck(JsonElement o)
    {
        if (!o.TryGetProperty("rid", out var rid) || rid.ValueKind != JsonValueKind.String)
            return ErrorCode.FieldRequired;
        if (!o.TryGetProperty("offset", out var off)) return ErrorCode.FieldRequired;
        if (off.ValueKind == JsonValueKind.Number) return null;
        if (off.ValueKind == JsonValueKind.String)
        {
            foreach (char ch in off.GetString()!)
                if (ch < '0' || ch > '9') return ErrorCode.InvalidJson;
            return off.GetString()!.Length == 0 ? ErrorCode.FieldBoundary : null;
        }
        return ErrorCode.InvalidJson;
    }

    static ErrorCode? ValidateRows(JsonElement o)
    {
        if (!o.TryGetProperty("sid", out var sid) || sid.ValueKind != JsonValueKind.String)
            return ErrorCode.FieldRequired;
        if (string.IsNullOrEmpty(sid.GetString())) return ErrorCode.FieldBoundary;
        if (!o.TryGetProperty("rows", out var rows) || rows.ValueKind != JsonValueKind.Array)
            return ErrorCode.FieldRequired;
        return null;
    }

    static ErrorCode? ValidateError(JsonElement o)
    {
        if (!o.TryGetProperty("rid", out var rid) || rid.ValueKind != JsonValueKind.String)
            return ErrorCode.FieldRequired;
        if (!o.TryGetProperty("code", out var code) || code.ValueKind != JsonValueKind.String)
            return ErrorCode.FieldRequired;
        return null;
    }

    static bool Utf8Rfc3629Valid(ReadOnlySpan<byte> s)
    {
        int i = 0;
        while (i < s.Length)
        {
            int c = s[i];
            if (c == 0) return false;
            if (c <= 0x7F) i++;
            else if (c >= 0xC2 && c <= 0xDF)
            {
                if (i + 1 >= s.Length || (s[i + 1] & 0xC0) != 0x80) return false;
                i += 2;
            }
            else if (c >= 0xE0 && c <= 0xEF)
            {
                if (i + 2 >= s.Length) return false;
                int b1 = s[i + 1], b2 = s[i + 2];
                if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80) return false;
                if (c == 0xE0 && b1 < 0xA0) return false;
                if (c == 0xED && b1 >= 0xA0) return false;
                i += 3;
            }
            else if (c >= 0xF0 && c <= 0xF4)
            {
                if (i + 3 >= s.Length) return false;
                int b1 = s[i + 1];
                if ((b1 & 0xC0) != 0x80 || (s[i + 2] & 0xC0) != 0x80 || (s[i + 3] & 0xC0) != 0x80) return false;
                if (c == 0xF0 && b1 < 0x90) return false;
                if (c == 0xF4 && b1 >= 0x90) return false;
                i += 4;
            }
            else return false;
        }
        return true;
    }

    static bool KnownCommand(byte cmd) => cmd is 1 or 2 or 10 or 11 or 20 or 127;

    static string? CommandOp(int cmd) => cmd switch
    {
        1 => "HELLO",
        2 => "WELCOME",
        10 => "PUBLISH",
        11 => "ACK",
        20 => "ROWS",
        127 => "ERROR",
        _ => null
    };

    public static string ErrorName(ErrorCode code) => code switch
    {
        ErrorCode.TooShort => "TOO_SHORT",
        ErrorCode.InvalidLength => "INVALID_LENGTH",
        ErrorCode.UnsupportedVersion => "UNSUPPORTED_VERSION",
        ErrorCode.UnknownCommand => "UNKNOWN_COMMAND",
        ErrorCode.TrailingBytes => "TRAILING_BYTES",
        ErrorCode.InvalidUtf8 => "INVALID_UTF8",
        ErrorCode.InvalidJson => "INVALID_JSON",
        ErrorCode.OpMismatch => "OP_MISMATCH",
        ErrorCode.FieldRequired => "FIELD_REQUIRED",
        ErrorCode.FieldBoundary => "FIELD_BOUNDARY",
        _ => code.ToString().ToUpperInvariant()
    };
}