import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import volts.client.VoltsSession;

public final class FilterExit {
    public static void main(String[] args) throws Exception {
        var uri = URI.create(System.getenv().getOrDefault("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws"));
        var timeout = Duration.ofSeconds(10);
        try (var session = VoltsSession.connect(uri, timeout)) {
            var key = "JAVA-" + UUID.randomUUID();
            var where = "/key = '" + key + "' AND /status = 'ONLINE'";
            var sub = session.subscribe("open", "sensors", where);
            var entry = session.publish("sensors", key, Map.of("status", "ONLINE"));
            boolean visible = false;
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                var frame = session.receive(Duration.ofNanos(deadline - System.nanoTime()));
                if (!sub.get("sid").equals(frame.get("sid"))) continue;
                var op = frame.get("op").getAsString();
                if (op.equals("GAP") || op.equals("END")) throw new IllegalStateException(frame.toString());
                if (!op.equals("UPSERT") && !op.equals("REMOVE")) continue;
                if (!key.equals(frame.get("key").getAsString())) throw new IllegalStateException(frame.toString());
                if (!visible && op.equals("UPSERT") && entry.get("offset").equals(frame.get("version"))) {
                    visible = true;
                    session.publish("sensors", key, Map.of("status", "OFFLINE"));
                } else if (visible && op.equals("REMOVE") && frame.get("reason").getAsString().equals("FILTER_EXIT")) {
                    System.out.println(key + " went offline, removed from the online sensors view");
                    break;
                } else {
                    throw new IllegalStateException(frame.toString());
                }
            }
        }
    }
}
