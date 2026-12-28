using System;
using System.Buffers.Binary;
using System.Text;

/** Standalone flux.bin.v1 decoder for shared clients/fixtures (P02). */
public static class BinaryWire
{
    public const int HeaderLen = 40;
    public const int Major = 1;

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

    public sealed class Frame
    {
        public int TotalLen;
        public int Command;
        public long IngestNs;
        public long Correlation;
        public byte[] Payload = Array.Empty<byte>();
        public int Consumed;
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
        if (Decode(buffer, frame) != true) return s_lastWireError;
        return ValidatePayload(frame);
    }

    public static bool? Decode(ReadOnlySpan<byte> buffer, Frame frame)
    {
        if (buffer.Length < HeaderLen) return null;
        long total = BinaryPrimitives.ReadUInt32BigEndian(buffer);
        frame.TotalLen = (int)total;
        if (total < HeaderLen)
        {
            s_lastWireError = ErrorCode.InvalidLength;
            return false;
        }
        if (buffer.Length < total) return null;
        if (buffer[4] != Major)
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
        frame.IngestNs = BinaryPrimitives.ReadInt64BigEndian(buffer.Slice(24, 8));
        frame.Correlation = BinaryPrimitives.ReadInt64BigEndian(buffer.Slice(32, 8));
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
            int vlen = BinaryPrimitives.ReadUInt16BigEndian(buffer.Slice(pos + 2, 2));
            pos += 4;
            if (pos + vlen > extEnd)
            {
                s_lastWireError = ErrorCode.TooShort;
                return false;
            }
            pos += vlen;
        }
        frame.Payload = buffer.Slice(pos, (int)total - pos).ToArray();
        frame.Consumed = (int)total;
        return true;
    }

    public static ErrorCode? ValidatePayload(Frame frame)
    {
        if (!System.Text.Unicode.Utf8.IsValid(frame.Payload))
            return ErrorCode.InvalidUtf8;
        try
        {
            string doc = Encoding.UTF8.GetString(frame.Payload);
            if (doc.Contains('\0')) return ErrorCode.InvalidUtf8;
            string? op = StringField(doc, "op");
            if (op == null) return ErrorCode.InvalidJson;
            string? expected = CommandOp(frame.Command);
            if (expected == null || expected != op) return ErrorCode.OpMismatch;
            return frame.Command switch
            {
                1 => string.IsNullOrEmpty(StringField(doc, "rid")) || !doc.Contains("\"versions\"")
                    ? (StringField(doc, "rid") == "" ? ErrorCode.FieldBoundary : ErrorCode.FieldRequired)
                    : null,
                2 => !doc.Contains("\"version\"") || !doc.Contains("\"sessionId\"")
                    ? ErrorCode.FieldRequired
                    : string.IsNullOrEmpty(StringField(doc, "sessionId")) ? ErrorCode.FieldBoundary : null,
                10 => ValidatePublish(doc),
                11 => StringField(doc, "rid") == null || !doc.Contains("\"offset\"") ? ErrorCode.FieldRequired : null,
                20 => string.IsNullOrEmpty(StringField(doc, "sid")) ? ErrorCode.FieldRequired : null,
                127 => StringField(doc, "rid") == null || !doc.Contains("\"code\"") ? ErrorCode.FieldRequired : null,
                _ => null
            };
        }
        catch (DecoderFallbackException)
        {
            return ErrorCode.InvalidUtf8;
        }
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

    static ErrorCode? ValidatePublish(string doc)
    {
        if (StringField(doc, "rid") == null) return ErrorCode.FieldRequired;
        var topic = StringField(doc, "topic");
        if (topic == null) return ErrorCode.FieldRequired;
        if (topic.Length > 256) return ErrorCode.FieldBoundary;
        if (!doc.Contains("\"key\"") || !doc.Contains("\"data\"")) return ErrorCode.FieldRequired;
        return null;
    }

    static string? StringField(string json, string key)
    {
        var needle = $"\"{key}\"";
        int at = json.IndexOf(needle, StringComparison.Ordinal);
        if (at < 0) return null;
        int colon = json.IndexOf(':', at);
        if (colon < 0) return null;
        int i = colon + 1;
        while (i < json.Length && char.IsWhiteSpace(json[i])) i++;
        if (i >= json.Length || json[i] != '"') return null;
        i++;
        var sb = new StringBuilder();
        while (i < json.Length && json[i] != '"')
        {
            if (json[i] == '\\' && i + 1 < json.Length)
            {
                sb.Append(json[i + 1]);
                i += 2;
            }
            else sb.Append(json[i++]);
        }
        return sb.ToString();
    }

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