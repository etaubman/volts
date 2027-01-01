import com.google.gson.JsonObject;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import org.agrona.concurrent.UnsafeBuffer;
import org.volts.protobuf.QuoteOuterClass.Quote;
import org.volts.sbe.MessageHeaderDecoder;
import org.volts.sbe.MessageHeaderEncoder;
import org.volts.sbe.QuoteDecoder;
import org.volts.sbe.QuoteEncoder;
import org.volts.sbe.Status;
import volts.client.NativeSession;
import volts.client.NativeSession.Profile;
import volts.client.VoltsSession;
import volts.wire.NativeWire;
import volts.wire.NativeWire.Change;
import volts.wire.NativeWire.Floor;

/** Independent generated SBE and Protobuf peer for the fixed quote schema. */
public final class NativePeer {
    private static final String ROOT = "spec/sbe/v1/";
    private static final long SIZE = 9_007_199_254_740_993L;
    private static final long TIME = 1_710_000_000_123_456_789L;
    private static final long PRICE = 1_234_500L;
    private static void check(boolean success) {
        if (!success) throw new AssertionError("Native conformance mismatch");
    }

    private static byte[] aapl(boolean matching) {
        byte[] bytes = new byte[40];
        new io.volts.example.QuoteEncoder().wrapAndApplyHeader(new UnsafeBuffer(bytes), 0,
                new io.volts.example.MessageHeaderEncoder()).symbol("AAPL")
                .bid(matching ? 100_250_000 : 100_240_000).ask(100_270_000).eventTime(SIZE);
        return bytes;
    }

    private static byte[] quote(Profile profile, boolean open) {
        if (profile == Profile.PROTOBUF) {
            return Quote.newBuilder().setSymbol("ACME").setPrice(PRICE).setSize(SIZE)
                    .setEventTime(TIME).setStatus(open ? Quote.Status.OPEN : Quote.Status.FILLED)
                    .build().toByteArray();
        }
        byte[] bytes = new byte[MessageHeaderEncoder.ENCODED_LENGTH + QuoteEncoder.BLOCK_LENGTH];
        new QuoteEncoder().wrapAndApplyHeader(new UnsafeBuffer(bytes), 0, new MessageHeaderEncoder())
                .symbol("ACME").price(PRICE).size(SIZE).eventTime(TIME)
                .status(open ? Status.OPEN : Status.FILLED);
        return bytes;
    }

    private static void verify(Profile profile, byte[] bytes) throws Exception {
        check(Arrays.equals(bytes, quote(profile, true)));
        if (profile == Profile.PROTOBUF) {
            Quote q = Quote.parseFrom(bytes);
            check(q.getSize() == SIZE && q.getPrice() == PRICE && q.getEventTime() == TIME);
            check(q.getSymbol().equals("ACME") && q.getStatus() == Quote.Status.OPEN);
        } else {
            QuoteDecoder q = new QuoteDecoder().wrapAndApplyHeader(new UnsafeBuffer(bytes), 0, new MessageHeaderDecoder());
            check(q.size() == SIZE && q.price() == PRICE && q.eventTime() == TIME);
            check(q.symbol().equals("ACME") && q.status() == Status.OPEN);
        }
    }

    public static void main(String[] args) throws Exception {
        for (Profile profile : Profile.values()) {
            verify(profile, Files.readAllBytes(Path.of(ROOT + (profile == Profile.SBE ? "quote.sbe" : "quote.pb"))));
        }
        NativeWire.Row vector = NativeWire.delivery(Files.readAllBytes(Path.of(ROOT + "vectors/delivery.bin")));
        check(vector.offset() == SIZE && vector.version() == SIZE && vector.dseq() == 1);
        verify(Profile.SBE, vector.payload());
        check(Arrays.equals(Files.readAllBytes(Path.of(ROOT + "vectors/publish.bin")),
                NativeWire.publish(7, SIZE, "ACME", "p1", 1, 0L, Floor.DURABLE, vector.payload())));
        if (args.length == 0) {
            System.out.println("Java generated SBE and Protobuf vectors passed");
            return;
        }
        boolean aapl = args[1].equals("AAPL");
        boolean fixed = aapl || args[1].equals("FIXED");
        Profile profile = fixed ? Profile.SBE : Profile.valueOf(args[1]);
        String key = aapl ? "AAPL" : "ACME";
        String token = System.getenv("VOLTS_TEST_TOKEN");
        Floor floor = aapl ? Floor.APPLIED : Floor.DURABLE;
        URI uri = URI.create(args[0]);
        NativeSession config;
        if (fixed) {
            String file = (aapl ? "aapl" : "quote-durable") + ".layout.json";
            var spec = com.google.gson.JsonParser.parseString(Files.readString(Path.of(ROOT + file))).getAsJsonObject();
            var schema = new NativeSession.FixedLayout(spec.get("manifestHash").getAsString(),
                    spec.get("schemaId").getAsInt(), spec.get("templateId").getAsInt(),
                    spec.get("layoutVersion").getAsInt(), spec.get("blockLength").getAsInt());
            config = NativeSession.fixedSbe(uri, spec.get("topic").getAsString(), 1, args[2], schema, token);
        } else {
            config = new NativeSession(uri, profile, "quotes", 1, args[2], token);
        }
        long initial = Long.parseLong(args[4]);
        if (args[3].equals("recover")) {
            // The fixture writer disappeared without consuming its ACK. Bind anew
            // and reconcile identical business content through the other codec.
            try (var pub = config.publisher(Floor.DURABLE)) {
                var ack = pub.publish("ACME", quote(profile, true), "p1", 1, 0L);
                check(ack.duplicate() && ack.offset() == 1 && ack.version() == 1);
                try {
                    pub.publish("ACME", quote(profile, false), "p1", 1, 0L);
                    throw new AssertionError("Changed retry should conflict");
                } catch (VoltsSession.BrokerException e) {
                    check(e.frame.get("code").getAsString().equals("SEQUENCE_CONFLICT"));
                }
                var delete = pub.publish("ACME", new byte[0], "p1", 2, 1L);
                check(!delete.duplicate() && delete.offset() == 2);
            }
        } else if (args[3].equals("publish")) {
            try (var pub = config.publisher(floor)) {
                boolean[] open = {true, false, true, false};
                for (int i = 0; i < open.length; i++) {
                    byte[] body = i == 3 ? new byte[0] : (aapl ? aapl(open[i]) : quote(profile, open[i]));
                    var ack = pub.publish(key, body, "java-" + args[1], 1 + i, null);
                    check(ack.offset() == initial + i + 1 && ack.version() == ack.offset() && !ack.duplicate());
                }
            }
        } else {
            JsonObject where = new JsonObject();
            where.addProperty("field", aapl ? "bid" : "status");
            where.addProperty("op", "eq");
            where.addProperty("value", aapl ? "100.250000" : "OPEN");
            try (var sub = config.subscriber(null, where)) {
                check(sub.receive().equals(new NativeSession.Boundary(true, initial)));
                check(sub.receive().equals(new NativeSession.Boundary(false, initial)));
                System.out.println("READY");
                Change[] changes = {Change.UPSERT, Change.FILTER_EXIT, Change.UPSERT, Change.DELETE};
                for (int i = 0; i < changes.length; i++) {
                    // The writer JVM starts after READY and may still be warming up.
                    var row = ((NativeSession.Delivery) sub.receive(Duration.ofSeconds(30))).row();
                    check(row.offset() == initial + i + 1 && row.version() == row.offset());
                    check(row.change() == changes[i] && row.dseq() == 1 + i && row.key().equals(key));
                    if (fixed && i != 0) check(row.previousVersion() == row.offset() - 1);
                    if (row.change() == Change.UPSERT) {
                        if (aapl) check(Arrays.equals(row.payload(), aapl(true)));
                        else verify(profile, row.payload());
                    }
                }
            }
            try (var replay = config.subscriber(initial + 1, where)) {
                check(replay.receive().equals(new NativeSession.Boundary(true, initial + 4)));
                for (Change c : new Change[]{Change.FILTER_EXIT, Change.UPSERT, Change.DELETE}) {
                    var row = ((NativeSession.Delivery) replay.receive()).row();
                    check(row.change() == c);
                }
                check(replay.receive().equals(new NativeSession.Boundary(false, initial + 4)));
            }
        }
        System.out.println("Java " + args[1] + " " + args[3] + " passed");
    }
}
