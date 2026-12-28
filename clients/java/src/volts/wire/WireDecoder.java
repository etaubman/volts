package volts.wire;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Standalone flux.bin.v1 decoder with strict JSON payload validation (P02 fixtures). */
public final class WireDecoder {
    public static final int HEADER_LEN = 40;
    public static final int MAJOR = 1;
    public static final int MAX_PAYLOAD_BYTES = 262_144;

    public enum Outcome { OK, INCOMPLETE, ERROR }

    public enum ErrorCode {
        TOO_SHORT,
        INVALID_LENGTH,
        UNSUPPORTED_VERSION,
        UNKNOWN_COMMAND,
        TRAILING_BYTES,
        INVALID_UTF8,
        INVALID_JSON,
        OP_MISMATCH,
        FIELD_REQUIRED,
        FIELD_BOUNDARY
    }

    public static final class Extension {
        public int type;
        public byte[] value;
    }

    public static final class Header {
        public int totalLen;
        public int major;
        public int command;
        public int flags;
        public long topicHandle;
        public long subHandle;
        public long sourceOffset;
        public long ingestNs;
        public long correlation;
    }

    public static final class Frame {
        public final Header header = new Header();
        public final List<Extension> extensions = new ArrayList<>();
        public byte[] payload = new byte[0];
        public int consumed;
    }

    private static ErrorCode lastWireError = ErrorCode.INVALID_LENGTH;

    private WireDecoder() {}

    public static Outcome decode(byte[] buffer, Frame out) {
        out.extensions.clear();
        if (buffer == null || out == null) {
            return Outcome.ERROR;
        }
        if (buffer.length < HEADER_LEN) {
            return Outcome.INCOMPLETE;
        }
        ByteBuffer buf = ByteBuffer.wrap(buffer).order(ByteOrder.BIG_ENDIAN);
        long total = buf.getInt() & 0xFFFFFFFFL;
        out.header.totalLen = (int) total;
        if (total < HEADER_LEN) {
            lastWireError = ErrorCode.INVALID_LENGTH;
            return Outcome.ERROR;
        }
        if (buffer.length < total) {
            return Outcome.INCOMPLETE;
        }
        out.header.major = buffer[4] & 0xFF;
        if (out.header.major != MAJOR) {
            return Outcome.ERROR;
        }
        out.header.command = buffer[5] & 0xFF;
        if (!knownCommand(out.header.command)) {
            lastWireError = ErrorCode.UNKNOWN_COMMAND;
            return Outcome.ERROR;
        }
        out.header.flags = buf.getShort(6) & 0xFFFF;
        out.header.topicHandle = buf.getInt(8) & 0xFFFFFFFFL;
        out.header.subHandle = buf.getInt(12) & 0xFFFFFFFFL;
        out.header.sourceOffset = buf.getLong(16);
        out.header.ingestNs = buf.getLong(24);
        out.header.correlation = buf.getLong(32);
        int pos = HEADER_LEN;
        if (pos + 4 > total) {
            lastWireError = ErrorCode.TOO_SHORT;
            return Outcome.ERROR;
        }
        long extTotal = buf.getInt(pos) & 0xFFFFFFFFL;
        pos += 4;
        if (pos + extTotal > total) {
            lastWireError = ErrorCode.INVALID_LENGTH;
            return Outcome.ERROR;
        }
        int extEnd = pos + (int) extTotal;
        while (pos < extEnd) {
            if (pos + 4 > extEnd) {
                lastWireError = ErrorCode.TOO_SHORT;
                return Outcome.ERROR;
            }
            int ty = ((buffer[pos] & 0xFF) << 8) | (buffer[pos + 1] & 0xFF);
            int vlen = ((buffer[pos + 2] & 0xFF) << 8) | (buffer[pos + 3] & 0xFF);
            pos += 4;
            if (pos + vlen > extEnd) {
                lastWireError = ErrorCode.TOO_SHORT;
                return Outcome.ERROR;
            }
            Extension ext = new Extension();
            ext.type = ty;
            ext.value = java.util.Arrays.copyOfRange(buffer, pos, pos + vlen);
            out.extensions.add(ext);
            pos += vlen;
        }
        out.payload = java.util.Arrays.copyOfRange(buffer, pos, (int) total);
        out.consumed = (int) total;
        return Outcome.OK;
    }

    public static ErrorCode decodeExact(byte[] buffer, Frame out) {
        if (buffer == null || buffer.length < HEADER_LEN) {
            return ErrorCode.TOO_SHORT;
        }
        long total = ByteBuffer.wrap(buffer).order(ByteOrder.BIG_ENDIAN).getInt() & 0xFFFFFFFFL;
        if (total < HEADER_LEN) {
            return ErrorCode.INVALID_LENGTH;
        }
        if (buffer.length < total) {
            return ErrorCode.TOO_SHORT;
        }
        if (buffer.length > total) {
            return ErrorCode.TRAILING_BYTES;
        }
        if ((buffer[4] & 0xFF) != MAJOR) {
            return ErrorCode.UNSUPPORTED_VERSION;
        }
        if (!knownCommand(buffer[5] & 0xFF)) {
            return ErrorCode.UNKNOWN_COMMAND;
        }
        Outcome outcome = decode(buffer, out);
        if (outcome == Outcome.INCOMPLETE) {
            return ErrorCode.TOO_SHORT;
        }
        if (outcome == Outcome.ERROR) {
            return lastWireError;
        }
        return validatePayload(out);
    }

    public static ErrorCode validatePayload(Frame frame) {
        if (frame.payload.length > MAX_PAYLOAD_BYTES) {
            return ErrorCode.FIELD_BOUNDARY;
        }
        if (!rfc3629Utf8(frame.payload)) {
            return ErrorCode.INVALID_UTF8;
        }
        StrictJson.TopObject parsed;
        try {
            parsed = StrictJson.parseTopObject(trimUtf8(frame.payload));
        } catch (IOException ex) {
            return ErrorCode.INVALID_JSON;
        }
        JsonObject root = parsed.fields;
        JsonElement opEl = root.get("op");
        if (!(opEl instanceof JsonPrimitive p) || !p.isString()) {
            return ErrorCode.INVALID_JSON;
        }
        String op = p.getAsString();
        String expected = commandOp(frame.header.command);
        if (expected == null || !expected.equals(op)) {
            return ErrorCode.OP_MISMATCH;
        }
        return switch (frame.header.command) {
            case 1 -> validateHello(root);
            case 2 -> validateWelcome(root);
            case 10 -> validatePublish(root);
            case 11 -> validateAck(root);
            case 20 -> validateRows(root);
            case 127 -> validateError(root);
            default -> null;
        };
    }

    private static byte[] trimUtf8(byte[] in) {
        int start = 0;
        int end = in.length;
        while (start < end && isWs(in[start])) {
            start++;
        }
        while (end > start && isWs(in[end - 1])) {
            end--;
        }
        return java.util.Arrays.copyOfRange(in, start, end);
    }

    private static boolean isWs(byte b) {
        return b == ' ' || b == '\t' || b == '\n' || b == '\r';
    }

    private static boolean rfc3629Utf8(byte[] s) {
        int i = 0;
        while (i < s.length) {
            int c = s[i] & 0xFF;
            if (c == 0) {
                return false;
            }
            if (c <= 0x7F) {
                i++;
            } else if (c >= 0xC2 && c <= 0xDF) {
                if (i + 1 >= s.length || (s[i + 1] & 0xC0) != 0x80) {
                    return false;
                }
                i += 2;
            } else if (c >= 0xE0 && c <= 0xEF) {
                if (i + 2 >= s.length) {
                    return false;
                }
                int b1 = s[i + 1] & 0xFF, b2 = s[i + 2] & 0xFF;
                if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80) {
                    return false;
                }
                if (c == 0xE0 && b1 < 0xA0) {
                    return false;
                }
                if (c == 0xED && b1 >= 0xA0) {
                    return false;
                }
                i += 3;
            } else if (c >= 0xF0 && c <= 0xF4) {
                if (i + 3 >= s.length) {
                    return false;
                }
                int b1 = s[i + 1] & 0xFF, b2 = s[i + 2] & 0xFF, b3 = s[i + 3] & 0xFF;
                if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) {
                    return false;
                }
                if (c == 0xF0 && b1 < 0x90) {
                    return false;
                }
                if (c == 0xF4 && b1 >= 0x90) {
                    return false;
                }
                i += 4;
            } else {
                return false;
            }
        }
        return true;
    }

    private static ErrorCode validateHello(JsonObject o) {
        JsonElement rid = o.get("rid");
        if (rid == null) {
            return ErrorCode.FIELD_REQUIRED;
        }
        if (!(rid instanceof JsonPrimitive p) || !p.isString()) {
            return ErrorCode.INVALID_JSON;
        }
        if (p.getAsString().isEmpty()) {
            return ErrorCode.FIELD_BOUNDARY;
        }
        if (!(o.get("versions") instanceof JsonArray)) {
            return o.has("versions") ? ErrorCode.INVALID_JSON : ErrorCode.FIELD_REQUIRED;
        }
        return null;
    }

    private static ErrorCode validateWelcome(JsonObject o) {
        JsonElement ver = o.get("version");
        if (!(ver instanceof JsonPrimitive p) || !p.isNumber()) {
            return ver == null ? ErrorCode.FIELD_REQUIRED : ErrorCode.INVALID_JSON;
        }
        if (!stringField(o, "sessionId", true)) {
            return fieldMissingOrBoundary(o, "sessionId");
        }
        return null;
    }

    private static ErrorCode validatePublish(JsonObject o) {
        if (!o.has("rid")) {
            return ErrorCode.FIELD_REQUIRED;
        }
        String rid = stringValue(o, "rid");
        if (rid == null) {
            return ErrorCode.INVALID_JSON;
        }
        if (rid.isEmpty()) {
            return ErrorCode.FIELD_BOUNDARY;
        }
        if (!o.has("topic")) {
            return ErrorCode.FIELD_REQUIRED;
        }
        String topic = stringValue(o, "topic");
        if (topic == null) {
            return ErrorCode.INVALID_JSON;
        }
        if (topic.isEmpty()) {
            return ErrorCode.FIELD_BOUNDARY;
        }
        if (topic.length() > 256) {
            return ErrorCode.FIELD_BOUNDARY;
        }
        if (!stringField(o, "key", false)) {
            return ErrorCode.FIELD_REQUIRED;
        }
        if (!(o.get("data") instanceof JsonObject)) {
            return ErrorCode.FIELD_REQUIRED;
        }
        return null;
    }

    private static ErrorCode validateAck(JsonObject o) {
        if (!stringField(o, "rid", false)) {
            return ErrorCode.FIELD_REQUIRED;
        }
        JsonElement off = o.get("offset");
        if (off == null) {
            return ErrorCode.FIELD_REQUIRED;
        }
        if (off instanceof JsonPrimitive p) {
            if (p.isNumber()) {
                return null;
            }
            if (p.isString()) {
                return offDigits(p.getAsString()) ? null : ErrorCode.INVALID_JSON;
            }
        }
        return ErrorCode.INVALID_JSON;
    }

    private static ErrorCode validateRows(JsonObject o) {
        if (!stringField(o, "sid", true)) {
            return fieldMissingOrBoundary(o, "sid");
        }
        if (!(o.get("rows") instanceof JsonArray)) {
            return ErrorCode.FIELD_REQUIRED;
        }
        return null;
    }

    private static ErrorCode validateError(JsonObject o) {
        if (!stringField(o, "rid", false)) {
            return ErrorCode.FIELD_REQUIRED;
        }
        if (!stringField(o, "code", false)) {
            return ErrorCode.FIELD_REQUIRED;
        }
        return null;
    }

    private static ErrorCode fieldMissingOrBoundary(JsonObject o, String key) {
        if (!o.has(key)) {
            return ErrorCode.FIELD_REQUIRED;
        }
        return ErrorCode.FIELD_BOUNDARY;
    }

    private static boolean offDigits(String s) {
        if (s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            if (ch < '0' || ch > '9') {
                return false;
            }
        }
        return true;
    }

    private static boolean stringField(JsonObject o, String key, boolean rejectEmpty) {
        String v = stringValue(o, key);
        if (v == null) {
            return false;
        }
        return !rejectEmpty || !v.isEmpty();
    }

    private static String stringValue(JsonObject o, String key) {
        JsonElement el = o.get(key);
        if (!(el instanceof JsonPrimitive p) || !p.isString()) {
            return null;
        }
        return p.getAsString();
    }

    private static boolean knownCommand(int cmd) {
        return switch (cmd) {
            case 1, 2, 10, 11, 20, 127 -> true;
            default -> false;
        };
    }

    private static String commandOp(int cmd) {
        return switch (cmd) {
            case 1 -> "HELLO";
            case 2 -> "WELCOME";
            case 10 -> "PUBLISH";
            case 11 -> "ACK";
            case 20 -> "ROWS";
            case 127 -> "ERROR";
            default -> null;
        };
    }
}