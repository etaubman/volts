import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.nio.file.Files;
import java.nio.file.Path;
import volts.wire.StrictJson;
import volts.wire.WireDecoder;

/** Fixture-driven flux.bin.v1 validation against clients/fixtures/catalog.json. */
public final class WireFixtureTest {
    public static void main(String[] args) throws Exception {
        JsonObject root =
                JsonParser.parseString(Files.readString(Path.of("clients/fixtures/catalog.json")))
                        .getAsJsonObject();
        JsonArray cases = root.getAsJsonArray("cases");
        int passed = 0;
        for (JsonElement el : cases) {
            JsonObject meta = el.getAsJsonObject();
            String id = meta.get("id").getAsString();
            String file = meta.get("file").getAsString();
            byte[] data = Files.readAllBytes(Path.of("clients/fixtures", file));
            String expect = meta.get("expect").getAsString();
            if (meta.has("frameDetails")) {
                JsonArray details = meta.getAsJsonArray("frameDetails");
                int offset = 0;
                for (JsonElement fd : details) {
                    byte[] chunk = java.util.Arrays.copyOfRange(data, offset, data.length);
                    WireDecoder.Frame frame = new WireDecoder.Frame();
                    if (WireDecoder.decode(chunk, frame) != WireDecoder.Outcome.OK ||
                            WireDecoder.validatePayload(frame) != null) {
                        throw new AssertionError(id + " frame decode");
                    }
                    assertFrame(fd.getAsJsonObject(), frame);
                    offset += frame.consumed;
                }
                if (offset != data.length) {
                    throw new AssertionError(id + " concat length");
                }
            } else if ("complete".equals(expect)) {
                WireDecoder.Frame frame = new WireDecoder.Frame();
                WireDecoder.ErrorCode err = WireDecoder.decodeExact(data, frame);
                if (err != null) {
                    throw new AssertionError(id + " expected complete got " + err);
                }
                assertFrame(meta, frame);
            } else {
                WireDecoder.Frame frame = new WireDecoder.Frame();
                WireDecoder.ErrorCode err = WireDecoder.decodeExact(data, frame);
                String code = meta.get("code").getAsString();
                if (err == null || !err.name().equals(code)) {
                    throw new AssertionError(id + " expected " + code + " got " + err);
                }
            }
            passed++;
        }
        System.out.println("java_wire_fixture_tests_ok passed=" + passed);
    }

    private static void assertFrame(JsonObject meta, WireDecoder.Frame frame) {
        if (meta.has("header")) {
            JsonObject h = meta.getAsJsonObject("header");
            assertEq(h.get("command").getAsInt(), frame.header.command);
            assertEq(h.get("flags").getAsInt(), frame.header.flags);
            assertEq(h.get("topicHandle").getAsLong(), frame.header.topicHandle);
            assertEq(h.get("subHandle").getAsLong(), frame.header.subHandle);
            assertEq(Long.parseUnsignedLong(h.get("ingestNs").getAsString()), frame.header.ingestNs);
            assertEq(Long.parseUnsignedLong(h.get("correlation").getAsString()), frame.header.correlation);
            assertEq(Long.parseUnsignedLong(h.get("sourceOffset").getAsString()), frame.header.sourceOffset);
        }
        if (meta.has("extensions")) {
            JsonArray ex = meta.getAsJsonArray("extensions");
            if (ex.size() != frame.extensions.size()) {
                throw new AssertionError("extension count");
            }
            for (int i = 0; i < ex.size(); i++) {
                JsonObject e = ex.get(i).getAsJsonObject();
                assertEq(e.get("type").getAsInt(), frame.extensions.get(i).type);
                String hex = e.get("valueHex").getAsString();
                byte[] val = hexToBytes(hex);
                if (!java.util.Arrays.equals(val, frame.extensions.get(i).value)) {
                    throw new AssertionError("extension value");
                }
            }
        }
        if (meta.has("payload")) {
            JsonObject expected = meta.getAsJsonObject("payload");
            JsonObject actual;
            try {
                actual = StrictJson.parseTopObject(trim(frame.payload)).fields;
            } catch (Exception ex) {
                throw new AssertionError("payload parse", ex);
            }
            if (!expected.equals(actual)) {
                throw new AssertionError("payload mismatch");
            }
        }
    }

    private static byte[] trim(byte[] in) {
        int s = 0, e = in.length;
        while (s < e && Character.isWhitespace(in[s])) {
            s++;
        }
        while (e > s && Character.isWhitespace(in[e - 1])) {
            e--;
        }
        return java.util.Arrays.copyOfRange(in, s, e);
    }

    private static byte[] hexToBytes(String hex) {
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    private static void assertEq(long a, long b) {
        if (a != b) {
            throw new AssertionError(a + " vs " + b);
        }
    }
}