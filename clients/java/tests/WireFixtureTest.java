import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.nio.file.Files;
import java.nio.file.Path;
import volts.wire.WireDecoder;

/** Fixture-driven flux.bin.v1 validation (clients/fixtures). */
public final class WireFixtureTest {
    public static void main(String[] args) throws Exception {
        String catalog = Files.readString(Path.of("clients/fixtures/catalog.json"));
        JsonObject root = JsonParser.parseString(catalog).getAsJsonObject();
        JsonArray cases = root.getAsJsonArray("cases");
        int passed = 0;
        for (var el : cases) {
            JsonObject meta = el.getAsJsonObject();
            String id = meta.get("id").getAsString();
            String file = meta.get("file").getAsString();
            byte[] data = Files.readAllBytes(Path.of("clients/fixtures", file));
            String expect = meta.get("expect").getAsString();
            if (meta.has("frames") && meta.get("frames").getAsInt() == 2) {
                WireDecoder.Frame first = new WireDecoder.Frame();
                if (WireDecoder.decode(data, first) != WireDecoder.Outcome.OK ||
                        WireDecoder.validatePayload(first) != null) {
                    throw new AssertionError("concat first " + id);
                }
                byte[] tail = java.util.Arrays.copyOfRange(data, first.consumed, data.length);
                WireDecoder.Frame second = new WireDecoder.Frame();
                if (WireDecoder.decode(tail, second) != WireDecoder.Outcome.OK ||
                        WireDecoder.validatePayload(second) != null ||
                        second.consumed != tail.length) {
                    throw new AssertionError("concat second " + id);
                }
            } else if ("complete".equals(expect)) {
                WireDecoder.Frame frame = new WireDecoder.Frame();
                WireDecoder.ErrorCode err = WireDecoder.decodeExact(data, frame);
                if (err != null) {
                    throw new AssertionError(id + " expected complete got " + err);
                }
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
}