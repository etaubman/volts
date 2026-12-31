import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import volts.client.VoltsSession;

public final class Unsubscribe {
    public static void main(String[] args) throws Exception {
        var uri = URI.create(System.getenv().getOrDefault("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws"));
        var timeout = Duration.ofSeconds(10);
        try (var session = VoltsSession.connect(uri, timeout)) {
            var key = "JAVA-" + UUID.randomUUID();
            var where = "/key = '" + key + "'";
            var panel = session.subscribe("panel", "sensors", where);
            session.subscribe("audit", "sensors", where);

            // Stop only the panel, using the epoch returned in ACCEPTED.
            session.unsubscribe("panel", panel.get("epoch").getAsInt());
            var ack = session.publish("sensors", key, Map.of("status", "ONLINE"));
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                var frame = session.receive(Duration.ofNanos(deadline - System.nanoTime()));
                var op = frame.get("op").getAsString();
                if (op.equals("GAP")) throw new IllegalStateException(frame.toString());
                if (!op.equals("UPSERT")) continue;
                if (!"audit".equals(frame.get("sid").getAsString())
                        || !key.equals(frame.get("key").getAsString())
                        || !ack.get("offset").equals(frame.get("version"))) {
                    throw new IllegalStateException(frame.toString());
                }
                System.out.println("Panel stopped, audit received " + key);
                break;
            }
        }
    }
}
