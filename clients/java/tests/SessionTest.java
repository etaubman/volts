package volts.client;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

public final class SessionTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final String ACK = "{\"op\":\"ACK\",\"rid\":\"1\",\"offset\":\"8\"}";

    private static class Script implements VoltsSession.Channel {
        final ArrayDeque<String> messages = new ArrayDeque<>();
        JsonObject sent;
        int closes;
        long requestDeadline;

        Script(String... frames) { messages.addAll(List.of(frames)); }

        public void send(String text, long deadline) {
            sent = JsonParser.parseString(text).getAsJsonObject();
            requestDeadline = deadline;
        }
        public String read(long deadline) throws TimeoutException {
            if (messages.isEmpty()) throw new TimeoutException();
            return messages.remove();
        }
        public void close() { closes++; }
    }

    interface Action { void run() throws Exception; }

    static <T extends Exception> T fails(Class<T> type, Action action) throws Exception {
        try {
            action.run();
        } catch (Exception e) {
            if (type.isInstance(e)) return type.cast(e);
            throw e;
        }
        throw new AssertionError("Expected " + type.getSimpleName());
    }

    private static void correlatedReplies() throws Exception {
        var script = new Script(
                "{\"op\":\"UPSERT\",\"sid\":\"first\"}",
                "{\"op\":\"ACK\",\"rid\":\"another\"}",
                "{\"op\":\"PROGRESS\",\"rid\":\"1\"}", ACK,
                "{\"op\":\"ERROR\",\"rid\":\"2\",\"code\":\"BAD_SCHEMA\"}") {
            @Override public String read(long deadline) throws TimeoutException {
                assert deadline == requestDeadline : "Unrelated frames renewed the timeout";
                return super.read(deadline);
            }
        };
        try (var session = new VoltsSession(script, TIMEOUT)) {
            var ack = session.publish("orders", "a\"b", Map.of("amount", 25));
            assert ack.get("offset").getAsString().equals("8");
            assert script.sent.get("key").getAsString().equals("a\"b");
            assert script.sent.getAsJsonObject("data").get("amount").getAsJsonPrimitive().isNumber();
            for (var wait : List.of(Duration.ZERO, Duration.ofMillis(-1))) {
                fails(TimeoutException.class, () -> session.receive(wait));
            }
            assert session.receive().get("sid").getAsString().equals("first");
            assert session.receive().get("rid").getAsString().equals("another");
            assert session.receive().get("op").getAsString().equals("PROGRESS");
            var refusal = fails(VoltsSession.BrokerException.class,
                    () -> session.subscribe("second", "other", "/region = 'EMEA'"));
            assert refusal.frame.get("code").getAsString().equals("BAD_SCHEMA");
            assert script.closes == 1;
            fails(IOException.class, session::receive);
            fails(IOException.class, () -> session.publish("orders", "key", Map.of()));
        }
        assert script.closes == 1;
    }

    private static void subscriptions() throws Exception {
        var script = new Script(
                "{\"op\":\"ACCEPTED\",\"rid\":\"1\",\"sid\":\"a\",\"epoch\":7}",
                "{\"op\":\"ROWS\",\"sid\":\"a\"}",
                "{\"op\":\"SNAPSHOT_END\",\"sid\":\"a\"}",
                "{\"op\":\"ACCEPTED\",\"rid\":\"2\",\"sid\":\"b\"}",
                "{\"op\":\"END\",\"sid\":\"a\"}",
                "{\"op\":\"ACK\",\"rid\":\"3\"}",
                "{\"op\":\"UPSERT\",\"sid\":\"b\",\"key\":\"東京\"}");
        try (var session = new VoltsSession(script, TIMEOUT)) {
            String filter = "/region = 'EMEA'";
            var accepted = session.subscribe("a", "orders", filter);
            assert script.sent.get("mode").getAsString().equals("snapshot_live");
            assert script.sent.get("where").getAsString().equals(filter);
            session.subscribe("b", "orders", null);
            assert !script.sent.has("where");
            session.unsubscribe("a", accepted.get("epoch").getAsInt());
            assert script.sent.get("op").getAsString().equals("UNSUBSCRIBE");
            assert script.sent.get("epoch").getAsInt() == 7;
            assert script.sent.get("sid").getAsString().equals("a");
            for (var op : List.of("ROWS", "SNAPSHOT_END", "END")) {
                assert session.receive().get("op").getAsString().equals(op);
            }
            assert session.receive().get("key").getAsString().equals("東京");
        }
    }

    private static void inboxLimit(int count, int length) throws Exception {
        String frame = "{\"op\":\"ROWS\"}";
        frame += " ".repeat(length - frame.length());
        var script = new Script();
        for (int i = 0; i < count; i++) script.messages.add(frame);
        script.messages.add(ACK);
        script.messages.add(frame);
        script.messages.add("{\"op\":\"ACK\",\"rid\":\"2\"}");
        script.messages.add(frame);
        try (var session = new VoltsSession(script, TIMEOUT)) {
            session.publish("orders", "a", Map.of());
            assert session.receive().get("op").getAsString().equals("ROWS");
            session.publish("orders", "b", Map.of()); // Reuse space released by receive().
            var overflow = fails(IOException.class, () -> session.publish("orders", "c", Map.of()));
            assert overflow.getMessage().contains("inbox full");
            assert script.closes == 1;
        }
    }

    public static void main(String[] args) throws Exception {
        if (!SessionTest.class.desiredAssertionStatus()) throw new IllegalStateException("Run with -ea");
        correlatedReplies();
        subscriptions();
        inboxLimit(1024, 32);
        inboxLimit(4, 1024 * 1024);
        for (String malformed : List.of("", "{}", "null", "[]", "{", "{op:'ACK'}",
                "{\"op\":3}", "{\"op\":null}", "{\"op\":[]}")) {
            var script = new Script(malformed);
            try (var session = new VoltsSession(script, TIMEOUT)) {
                fails(IOException.class, session::receive);
                assert script.closes == 1;
            }
        }
        var stalled = new Script("{\"op\":\"PROGRESS\"}");
        try (var session = new VoltsSession(stalled, TIMEOUT)) {
            fails(TimeoutException.class, () -> session.publish("orders", "id", Map.of()));
            assert stalled.closes == 1;
        }
        WebSocketTest.run();
        NativeSessionTest.run();
        PipelinedSessionTest.run();
        AsyncSessionTest.run();
        System.out.println("java_session_tests_ok");
    }
}
