import java.net.URI;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.UUID;
import volts.client.VoltsSession;

public final class SelectReadings {
    public static void main(String[] args) throws Exception {
        var uri = URI.create(System.getenv().getOrDefault("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws"));
        var timeout = Duration.ofSeconds(10);
        try (var session = VoltsSession.connect(uri, timeout)) {
            var batch = UUID.randomUUID().toString();
            var expected = new HashSet<String>();
            for (int i = 1; i <= 3; i++) {
                var key = batch + "-" + i;
                var status = i == 2 ? "OFFLINE" : "ONLINE";
                session.publish("sensors", key, Map.of("batch", batch, "status", status));
                if (status.equals("ONLINE")) expected.add(key);
            }

            var where = "/batch = '" + batch + "' AND /status = 'ONLINE'";
            var sub = session.subscribe("site", "sensors", where);
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                var frame = session.receive(Duration.ofNanos(deadline - System.nanoTime()));
                if (!sub.get("sid").equals(frame.get("sid"))) continue;
                var op = frame.get("op").getAsString();
                if (op.equals("GAP") || op.equals("END")) throw new IllegalStateException(frame.toString());
                if (op.equals("SNAPSHOT_END")) break;
                if (!op.equals("ROWS")) continue;
                for (var row : frame.getAsJsonArray("rows")) {
                    var key = row.getAsJsonObject().get("key").getAsString();
                    if (!expected.remove(key)) throw new IllegalStateException("Unexpected key " + key);
                    System.out.println("Online sensor " + key);
                }
            }
            if (!expected.isEmpty()) throw new IllegalStateException("Missing sensors " + expected);
        }
    }
}
