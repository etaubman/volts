package volts.wire;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/** Standalone flux.bin.v1 decoder with payload validation (P02 fixtures). */
public final class WireDecoder {
    public static final int HEADER_LEN = 40;
    public static final int MAJOR = 1;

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
        public byte[] payload = new byte[0];
        public int consumed;
    }

    private static ErrorCode lastWireError = ErrorCode.INVALID_LENGTH;

    private WireDecoder() {}

    public static Outcome decode(byte[] buffer, Frame out) {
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
            int vlen = ((buffer[pos + 2] & 0xFF) << 8) | (buffer[pos + 3] & 0xFF);
            pos += 4;
            if (pos + vlen > extEnd) {
                lastWireError = ErrorCode.TOO_SHORT;
                return Outcome.ERROR;
            }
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
        try {
            var decoder = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT);
            String doc = decoder.decode(java.nio.ByteBuffer.wrap(frame.payload)).toString();
            if (doc.indexOf('\0') >= 0) {
                return ErrorCode.INVALID_UTF8;
            }
            if (!doc.contains("\"op\"")) {
                return ErrorCode.INVALID_JSON;
            }
            String op = stringField(doc, "op");
            if (op == null) {
                return ErrorCode.INVALID_JSON;
            }
            String expected = commandOp(frame.header.command);
            if (expected == null || !expected.equals(op)) {
                return ErrorCode.OP_MISMATCH;
            }
            return switch (frame.header.command) {
                case 1 -> {
                    String rid = stringField(doc, "rid");
                    if (rid == null || rid.isEmpty() || !doc.contains("\"versions\"")) {
                        yield rid != null && rid.isEmpty() ? ErrorCode.FIELD_BOUNDARY : ErrorCode.FIELD_REQUIRED;
                    }
                    yield null;
                }
                case 2 -> {
                    if (!doc.contains("\"version\"") || !doc.contains("\"sessionId\"")) {
                        yield ErrorCode.FIELD_REQUIRED;
                    }
                    String sid = stringField(doc, "sessionId");
                    yield sid == null || sid.isEmpty() ? ErrorCode.FIELD_BOUNDARY : null;
                }
                case 10 -> {
                    if (stringField(doc, "rid") == null) {
                        yield ErrorCode.FIELD_REQUIRED;
                    }
                    String topic = stringField(doc, "topic");
                    if (topic == null) {
                        yield ErrorCode.FIELD_REQUIRED;
                    }
                    if (topic.length() > 256) {
                        yield ErrorCode.FIELD_BOUNDARY;
                    }
                    if (!doc.contains("\"key\"") || !doc.contains("\"data\"")) {
                        yield ErrorCode.FIELD_REQUIRED;
                    }
                    yield null;
                }
                case 11 -> {
                    if (stringField(doc, "rid") == null || !doc.contains("\"offset\"")) {
                        yield ErrorCode.FIELD_REQUIRED;
                    }
                    yield null;
                }
                case 20 -> {
                    String sid = stringField(doc, "sid");
                    yield sid == null || sid.isEmpty() ? ErrorCode.FIELD_REQUIRED : null;
                }
                case 127 -> {
                    if (stringField(doc, "rid") == null || !doc.contains("\"code\"")) {
                        yield ErrorCode.FIELD_REQUIRED;
                    }
                    yield null;
                }
                default -> null;
            };
        } catch (CharacterCodingException ex) {
            return ErrorCode.INVALID_UTF8;
        }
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

    private static String stringField(String json, String key) {
        String needle = "\"" + key + "\"";
        int at = json.indexOf(needle);
        if (at < 0) {
            return null;
        }
        int colon = json.indexOf(':', at);
        if (colon < 0) {
            return null;
        }
        int i = colon + 1;
        while (i < json.length() && Character.isWhitespace(json.charAt(i))) {
            i++;
        }
        if (i >= json.length() || json.charAt(i) != '"') {
            return null;
        }
        i++;
        StringBuilder out = new StringBuilder();
        while (i < json.length() && json.charAt(i) != '"') {
            if (json.charAt(i) == '\\' && i + 1 < json.length()) {
                out.append(json.charAt(i + 1));
                i += 2;
            } else {
                out.append(json.charAt(i++));
            }
        }
        return out.toString();
    }
}