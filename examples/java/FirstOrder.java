import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import volts.client.VoltsSession;

public final class FirstOrder {
    private static Map<String, String> order(String filled) {
        return Map.of("symbol", "VOD.L", "region", "EMEA", "status", "WORKING", "filled", filled);
    }

    public static void main(String[] args) throws Exception {
        var uri = URI.create(System.getenv().getOrDefault("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws"));
        var key = "JAVA-" + UUID.randomUUID();
        var sid = "orders-" + key;
        var timeout = Duration.ofSeconds(10);

        try (var session = VoltsSession.connect(uri, timeout)) {
            var seed = session.publish("orders", key, order("0"));
            var subscription = session.subscribe(sid, "orders", "/key = '" + key + "'");
            long deadline = System.nanoTime() + timeout.toNanos();
            int rows = 0;
            while (true) {
                var frame = session.receive(Duration.ofNanos(deadline - System.nanoTime()));
                if (!subscription.get("sid").equals(frame.get("sid"))) continue;
                var op = frame.get("op").getAsString();
                if ("GAP".equals(op) || "END".equals(op)) throw new IllegalStateException(frame.toString());
                if ("SNAPSHOT_END".equals(op)) break;
                if ("ROWS".equals(op)) {
                    for (var item : frame.getAsJsonArray("rows")) {
                        var row = item.getAsJsonObject();
                        if (!key.equals(row.get("key").getAsString())
                                || !seed.get("offset").equals(row.get("version"))) {
                            throw new IllegalStateException("Unexpected snapshot row " + row);
                        }
                        rows++;
                    }
                }
            }
            if (rows != 1) throw new IllegalStateException("Expected one snapshot row, got " + rows);
            System.out.println("Snapshot " + key + " working");

            var ack = session.publish("orders", key, order("25"));
            deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                var frame = session.receive(Duration.ofNanos(deadline - System.nanoTime()));
                if (!subscription.get("sid").equals(frame.get("sid"))) continue;
                var op = frame.get("op").getAsString();
                if ("GAP".equals(op) || "END".equals(op)) throw new IllegalStateException(frame.toString());
                if (!"UPSERT".equals(op)) continue;
                if (!key.equals(frame.get("key").getAsString())
                        || !ack.get("offset").equals(frame.get("version"))
                        || !"25".equals(frame.getAsJsonObject("data").get("filled").getAsString())) {
                    throw new IllegalStateException("Unexpected live order " + frame);
                }
                System.out.println("Live " + key + " fill 25 ACK " + ack.get("offset").getAsString());
                break;
            }
            session.unsubscribe(sid, subscription.get("epoch").getAsInt());
        }
    }
}
