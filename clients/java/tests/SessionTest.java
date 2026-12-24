package volts.client;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import com.google.gson.JsonParser;

public final class SessionTest {
    private static class Script implements VoltsSession.Channel {
        final ArrayDeque<String> messages = new ArrayDeque<>();
        String sent;
        boolean closed;

        Script(String... frames) { messages.addAll(List.of(frames)); }

        public void send(String text, long deadline) { sent = text; }
        public String read(long deadline) throws TimeoutException {
            if (messages.isEmpty()) throw new TimeoutException();
            return messages.remove();
        }
        public void close() { closed = true; }
    }

    public static void main(String[] args) throws Exception {
        var script = new Script(
                "{\"op\":\"UPSERT\",\"sid\":\"first\"}",
                "{\"op\":\"ACK\",\"rid\":\"another\"}",
                "{\"op\":\"ACK\",\"rid\":\"1\",\"offset\":\"8\"}",
                "{\"op\":\"ERROR\",\"rid\":\"2\",\"code\":\"BAD_SCHEMA\"}");
        var timeout = Duration.ofSeconds(1);
        try (var session = new VoltsSession(script, timeout)) {
            var ack = session.publish("orders", "a\"b", Map.of("amount", 25));
            assert ack.get("offset").getAsString().equals("8");
            var sent = JsonParser.parseString(script.sent).getAsJsonObject();
            assert sent.get("key").getAsString().equals("a\"b");
            assert sent.getAsJsonObject("data").get("amount").getAsJsonPrimitive().isNumber();
            assert session.receive().get("sid").getAsString().equals("first");
            assert session.receive().get("rid").getAsString().equals("another");
            try {
                session.subscribe("second", "other", "/region = 'EMEA'");
                throw new AssertionError("Expected refusal");
            } catch (VoltsSession.BrokerException e) {
                assert e.frame.get("code").getAsString().equals("BAD_SCHEMA");
                assert script.closed;
            }
        }

        for (String malformed : List.of("{}", "null", "[]", "{")) {
            try (var session = new VoltsSession(new Script(malformed), timeout)) {
                session.receive();
                throw new AssertionError("Accepted " + malformed);
            } catch (IOException expected) {}
        }
        var stalled = new Script("{\"op\":\"PROGRESS\"}");
        try (var session = new VoltsSession(stalled, timeout)) {
            session.publish("orders", "id", Map.of());
            throw new AssertionError("Expected timeout");
        } catch (TimeoutException expected) {
            assert stalled.closed;
        }
        System.out.println("java_session_tests_ok");
    }
}
