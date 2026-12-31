import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import volts.client.VoltsSession;

public final class PublishReading {
    public static void main(String[] args) throws Exception {
        var uri = URI.create(System.getenv().getOrDefault("VOLTS_WS_URL", "ws://127.0.0.1:9000/v1/ws"));
        var timeout = Duration.ofSeconds(10);
        try (var session = VoltsSession.connect(uri, timeout)) {
            var key = "sensor-a-" + UUID.randomUUID();
            var first = session.publish("config", key, Map.of("sensor", "sensor-a", "revision", 7120));
            var next = session.publish("config", key, Map.of("sensor", "sensor-a", "revision", 7125));

            // Other publishers may commit between these two writes.
            var before = first.get("offset").getAsBigInteger();
            var after = next.get("offset").getAsBigInteger();
            if (after.compareTo(before) <= 0) throw new IllegalStateException("Offset did not advance");
            System.out.println(key + " revision 7120 -> 7125, ACK offsets " + before + " -> " + after);
        }
    }
}
