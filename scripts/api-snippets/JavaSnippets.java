import java.time.Duration;
import java.util.Map;
import volts.client.VoltsSession;

final class JavaSnippets {
    static void snippets(VoltsSession session) throws Exception {
        session.publish("sensors", "S-1048", Map.of("status", "ONLINE", "value", "0"));
        session.subscribe("online", "sensors", "/status = 'ONLINE'");
        session.unsubscribe("online", 1);
        session.supports("snapshot");
        session.receive(Duration.ofSeconds(1));
    }
}
