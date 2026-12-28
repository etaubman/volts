package volts.client;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

public final class PipelinedSessionTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    /** Replies become readable only after a matching send, like a scripted broker. */
    private static final class PipelineScript implements VoltsSession.Channel {
        private final ArrayDeque<String> extras = new ArrayDeque<>();
        private final ArrayBlockingQueue<String> ready = new ArrayBlockingQueue<>(8);

        PipelineScript(String... afterSecondSend) {
            for (String frame : afterSecondSend) extras.add(frame);
        }

        @Override public void send(String text, long deadline) {
            JsonObject req = JsonParser.parseString(text).getAsJsonObject();
            String rid = req.get("rid").getAsString();
            try {
                ready.offer("{\"op\":\"ACK\",\"rid\":\"" + rid + "\",\"offset\":\"" + rid + "\"}", 1,
                        TimeUnit.SECONDS);
                if ("2".equals(rid) && !extras.isEmpty()) ready.offer(extras.remove());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        @Override public String read(long deadline) throws TimeoutException, InterruptedException {
            long remaining = deadline - System.nanoTime();
            String frame = ready.poll(remaining, TimeUnit.NANOSECONDS);
            if (frame == null) throw new TimeoutException();
            return frame;
        }

        @Override public void close() {}
    }

    private static JsonObject command(String op, String topic) {
        return JsonParser.parseString("{\"op\":\"" + op + "\",\"topic\":\"" + topic + "\"}")
                .getAsJsonObject();
    }

    static void run() throws Exception {
        var script = new PipelineScript("{\"op\":\"PROGRESS\",\"rid\":\"9\"}");
        try (var session = new VoltsPipelinedSession(script, TIMEOUT)) {
            String rid1 = session.submit(command("PUBLISH", "orders"), "ACK");
            String rid2 = session.submit(command("PUBLISH", "orders"), "ACK");
            var ack1 = session.awaitReply(rid1, TIMEOUT);
            var ack2 = session.awaitReply(rid2, TIMEOUT);
            assert ack1.get("offset").getAsString().equals("1");
            assert ack2.get("offset").getAsString().equals("2");
            assert session.receive().get("op").getAsString().equals("PROGRESS");
        }
        System.out.println("java_pipelined_tests_ok");
    }

    public static void main(String[] args) throws Exception {
        run();
    }
}