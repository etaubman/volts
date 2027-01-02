import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import volts.wire.NativeWire;
import volts.wire.NativeWire.Floor;

public final class NativeWireTest {
    private static final String ROOT = "spec/sbe/v1/";
    private static byte[] load(String file) throws IOException {
        return Files.readAllBytes(Path.of(ROOT + file));
    }
    private static void rejected(byte[] data) {
        try {
            NativeWire.delivery(data);
            throw new AssertionError("accepted malformed delivery");
        } catch (IOException expected) {
            // Rejected at the wire boundary.
        }
    }

    public static void main(String[] args) throws IOException {
        byte[] data = load("vectors/delivery.bin");
        var row = NativeWire.delivery(data);
        assert row.topicHandle() == 7 && row.subHandle() == 19 && row.epoch() == 3;
        assert row.offset() == 9007199254740993L && row.version() == row.offset();
        assert row.key().equals("ACME") && Arrays.equals(row.payload(), load("quote.sbe"));
        byte[] publish = NativeWire.publish(7, row.offset(), row.key(), "p1", 1, 0L, Floor.DURABLE, row.payload());
        assert Arrays.equals(publish, load("vectors/publish.bin"));
        rejected(publish);
        for (int n = 0; n < data.length; n++) rejected(Arrays.copyOf(data, n));
        rejected(Arrays.copyOf(data, data.length + 1));
        for (int pos : new int[]{4, 5, 7, 24, 40, 44, 45, 46, 47, 48, 49, 50, 68}) {
            byte[] bad = data.clone();
            bad[pos] = (byte) 255;
            rejected(bad);
        }
        byte[] aapl = load("provisional/quote.sbe");
        byte[] upsert = load("provisional/upsert.bin");
        rejected(upsert);
        var fixed = NativeWire.fixedDelivery(upsert);
        assert fixed.offset() == 11 && fixed.version() == 11 && fixed.previousVersion() == 10;
        assert fixed.dseq() == 2 && fixed.epoch() == 1 && fixed.ingestNs() == 9007199254740994L;
        assert fixed.key().equals("AAPL") && Arrays.equals(fixed.payload(), aapl);
        assert Arrays.equals(NativeWire.fixedPublish(7, 42, "AAPL", null, 0, null, Floor.APPLIED, aapl),
                              load("provisional/publish.bin"));
        var vectors = com.google.gson.JsonParser.parseString(new String(load("provisional/vectors.json"),
                java.nio.charset.StandardCharsets.UTF_8)).getAsJsonObject().getAsJsonArray("vectors");
        for (var entry : vectors) {
            var v = entry.getAsJsonObject();
            String id = v.get("id").getAsString();
            byte[] bytes = java.util.HexFormat.of().parseHex(v.get("hex").getAsString());
            if (id.equals("conditional-producer")) {
                assert Arrays.equals(NativeWire.fixedPublish(7, 42, "AAPL", "pub", 1, 10L, Floor.DURABLE, aapl), bytes);
            }
            if (id.equals("upsert") || id.equals("snapshot") || id.equals("remove")) {
                var event = NativeWire.fixedDelivery(bytes);
                assert event.change() == switch (id) {
                    case "upsert" -> NativeWire.Change.UPSERT;
                    case "snapshot" -> NativeWire.Change.SNAPSHOT;
                    default -> NativeWire.Change.DELETE;
                };
            } else {
                try {
                    NativeWire.fixedDelivery(bytes);
                    throw new AssertionError("Accepted as delivery: " + id);
                } catch (IOException expected) {
                    // Wrong direction or malformed.
                }
            }
        }
        System.out.println("java_native_wire_tests_ok");
    }
}
