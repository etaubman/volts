package volts.client;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.math.BigDecimal;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

final class AsyncSessionTest {
    private static final Duration WAIT = Duration.ofSeconds(5);

    private static final class Script implements VoltsSession.Channel {
        final LinkedBlockingQueue<JsonObject> commands = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<String> frames = new LinkedBlockingQueue<>();
        final AtomicInteger closes = new AtomicInteger();
        final CountDownLatch gate = new CountDownLatch(1);

        @Override public void send(String wire, long deadline) throws InterruptedException {
            commands.add(JsonParser.parseString(wire).getAsJsonObject());
            gate.await();
        }

        @Override public String read(long deadline) throws InterruptedException, TimeoutException {
            String s = frames.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (s == null) throw new TimeoutException();
            return s;
        }

        JsonObject take() throws Exception {
            var next = commands.poll(5, TimeUnit.SECONDS);
            if (next == null) throw new AssertionError("writer stalled");
            return next;
        }

        void reply(JsonObject command, String op) {
            var frame = new JsonObject();
            frame.addProperty("op", op);
            frame.add("rid", command.get("rid"));
            frame.add("key", command.get("key"));
            frames.add(frame.toString());
        }

        @Override public void close() {
            closes.incrementAndGet();
            gate.countDown();
        }
    }

    private static JsonObject result(CompletionStage<JsonObject> future) throws Exception {
        return future.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static Throwable failure(CompletionStage<JsonObject> future) throws Exception {
        try {
            result(future);
            throw new AssertionError("unexpected successful completion");
        } catch (ExecutionException e) {
            return e.getCause();
        }
    }

    private static void snapshots() throws Exception {
        String begin = "{\"op\":\"SNAPSHOT_BEGIN\",\"sid\":\"x\",\"epoch\":3,\"dseq\":\"1\",\"cut\":{\"0\":\"9\"}}";
        String page = "{\"op\":\"ROWS\",\"sid\":\"x\",\"epoch\":3,\"dseq\":\"2\",\"rows\":[{\"key\":\"k\"}]}";
        String end = "{\"op\":\"SNAPSHOT_END\",\"sid\":\"x\",\"epoch\":3,\"dseq\":\"3\",\"count\":\"1\",\"cut\":{\"0\":\"9\"}}";
        var script = new Script();
        try (var session = new VoltsPipelinedSession(script, WAIT)) {
            var received = new AtomicInteger();
            var result = session.readSnapshotAsync("x", 3, WAIT, rows -> received.addAndGet(rows.size()));
            assert failure(session.receiveAsync("x", WAIT)) instanceof IOException;
            assert failure(session.readSnapshotAsync("x", 3, WAIT, rows -> {})) instanceof IOException;
            script.frames.add(begin);
            script.frames.add(page);
            script.frames.add(end);
            script.frames.add("{\"op\":\"UPSERT\",\"sid\":\"x\"}");
            assert result(result).get("count").getAsInt() == 1;
            assert received.get() == 1;
            assert result(session.receiveAsync("x", WAIT)).get("op").getAsString().equals("UPSERT");
            var empty = session.readSnapshotAsync("x", 3, WAIT, rows -> { throw new AssertionError(); });
            script.frames.add(begin);
            script.frames.add(end.replace("\"3\"", "\"2\"").replace("\"1\"", "\"0\""));
            assert result(empty).get("count").getAsInt() == 0;
        }
        for (String bad : new String[]{
                end.replace("\"9\"", "\"8\""),
                end.replace("\"1\"", "\"2\""),
                end.replace("\"3\"", "\"4\""),
                end.replace(":3,", ":2,"),
                end.replace("SNAPSHOT_END", "UPSERT")}) {
            var wire = new Script();
            try (var session = new VoltsPipelinedSession(wire, WAIT)) {
                var partial = session.readSnapshotAsync("x", 3, WAIT, rows -> {});
                wire.frames.add(begin);
                wire.frames.add(page);
                wire.frames.add(bad);
                assert failure(partial) instanceof IOException;
            }
        }
        var slow = new Script();
        try (var session = new VoltsPipelinedSession(slow, WAIT)) {
            var partial = session.readSnapshotAsync("x", 3, Duration.ofMillis(80), rows -> {});
            slow.frames.add(begin);
            slow.frames.add(page);
            for (int i = 0; i < 128; ++i) slow.frames.add("{\"op\":\"HEARTBEAT\"}");
            assert failure(partial) instanceof TimeoutException;
        }
    }

    private static void demand() throws Exception {
        var demand = new AtomicInteger();
        var socket = (java.net.http.WebSocket) java.lang.reflect.Proxy.newProxyInstance(
                AsyncSessionTest.class.getClassLoader(), new Class<?>[]{java.net.http.WebSocket.class},
                (obj, method, args) -> {
                    assert method.getName().equals("request");
                    demand.addAndGet(Math.toIntExact((Long)args[0]));
                    return obj;
                });
        var channel = new WebSocketChannel(4, 6);
        channel.socket = socket;
        channel.onOpen(socket);
        assert demand.get() == 4;
        channel.onText(socket, "a", false);
        assert demand.get() == 5;
        channel.onText(socket, "b", true);
        for (String chunk : new String[]{"cd", "ef", "gh"}) channel.onText(socket, chunk, true);
        assert demand.get() == 5;
        assert channel.read(System.nanoTime() + WAIT.toNanos()).equals("ab");
        assert demand.get() == 5;
        assert channel.read(System.nanoTime() + WAIT.toNanos()).equals("cd");
        assert demand.get() == 7;
        assert channel.read(System.nanoTime() + WAIT.toNanos()).equals("ef");
        assert channel.read(System.nanoTime() + WAIT.toNanos()).equals("gh");
        assert demand.get() == 9;
    }

    private static final class Consumer implements Flow.Subscriber<JsonObject> {
        final LinkedBlockingQueue<JsonObject> rows = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Throwable> errors = new LinkedBlockingQueue<>();
        final CountDownLatch finished = new CountDownLatch(1);
        Flow.Subscription handle;

        public void onSubscribe(Flow.Subscription s) { handle = s; }
        public void onNext(JsonObject frame) { rows.add(frame); }
        public void onError(Throwable reason) { errors.add(reason); }
        public void onComplete() { finished.countDown(); }
    }

    private static void streams() throws Exception {
        var value = new BigDecimal("9007199254740993.00");
        assert Topic.fixedDecimal(value, 18, 2).equals("9007199254740993.00");
        for (var bad : new String[]{"10.0", "10.000", "100.00", "1E+5"}) {
            try {
                Topic.fixedDecimal(new BigDecimal(bad), 4, 2);
                throw new AssertionError(bad);
            } catch (IllegalArgumentException expected) { }
        }
        var wire = new Script();
        try (var session = new VoltsPipelinedSession(wire, WAIT)) {
            var owner = new Consumer();
            var other = new Consumer();
            var source = session.deliveries("screen", WAIT);
            source.subscribe(owner);
            source.subscribe(other);
            assert other.errors.poll(1, TimeUnit.SECONDS) instanceof IOException;
            assert failure(session.receiveAsync("screen", WAIT)) instanceof IOException;
            for (int i = 1; i <= 3; i++) {
                wire.frames.add("{\"op\":\"UPSERT\",\"sid\":\"screen\",\"dseq\":\"" + i + "\"}");
            }
            wire.frames.add("{\"op\":\"END\",\"sid\":\"screen\"}");
            wire.frames.add("{\"op\":\"UPSERT\",\"sid\":\"second\"}");
            assert result(session.receiveAsync("second", WAIT)).get("sid").getAsString().equals("second");
            assert owner.rows.isEmpty();
            owner.handle.request(1);
            assert owner.rows.poll(2, TimeUnit.SECONDS).get("dseq").getAsInt() == 1;
            assert owner.rows.poll(50, TimeUnit.MILLISECONDS) == null;
            owner.handle.request(Long.MAX_VALUE);
            assert owner.finished.await(2, TimeUnit.SECONDS);
            assert owner.rows.size() == 3;
            assert owner.rows.remove().get("dseq").getAsInt() == 2;
            assert owner.rows.remove().get("dseq").getAsInt() == 3;
            assert owner.rows.remove().get("op").getAsString().equals("END");
            var idle = new Consumer();
            source.subscribe(idle);
            idle.handle.request(1);
            idle.handle.cancel();
            var pending = session.receiveAsync("screen", WAIT);
            wire.frames.add("{\"op\":\"UPSERT\",\"sid\":\"screen\"}");
            assert result(pending).get("op").getAsString().equals("UPSERT");
            var invalid = new Consumer();
            source.subscribe(invalid);
            invalid.handle.request(1);
            invalid.handle.request(0);
            assert invalid.errors.poll(2, TimeUnit.SECONDS) instanceof IllegalArgumentException;
        }
    }

    static void run() throws Exception {
        demand();
        streams();
        snapshots();
        var wire = new Script();
        try (var session = new VoltsPipelinedSession(wire, WAIT)) {
            var a = session.subscribeAsync("A", "orders", null);
            var b = session.subscribeAsync("B", "orders", "qty > 0");
            var first = wire.take();
            assert wire.commands.isEmpty();
            wire.gate.countDown();
            var second = wire.take();
            assert second.get("where").getAsString().equals("qty > 0");
            var pending = session.receiveAsync("A", WAIT);
            assert failure(session.receiveAsync("A", WAIT)) instanceof IOException;
            wire.frames.add("{\"op\":\"ROWS\",\"sid\":\"B\"}");
            wire.reply(second, "ACCEPTED");
            wire.frames.add("{\"op\":\"ROWS\",\"sid\":\"A\"}");
            wire.frames.add("{\"op\":\"SNAPSHOT_END\",\"sid\":\"B\"}");
            wire.reply(first, "ACCEPTED");
            assert result(a).get("rid").getAsString().equals("1");
            assert result(b).get("rid").getAsString().equals("2");
            assert result(pending).get("sid").getAsString().equals("A");
            assert result(session.receiveAsync("B", WAIT)).get("op").getAsString().equals("ROWS");
            assert result(session.receiveAsync("B", WAIT)).get("op").getAsString().equals("SNAPSHOT_END");
            var bad = session.publishAsync("orders", "bad", Map.of());
            var good = session.publishAsync("orders", "good", Map.of());
            var x = wire.take();
            var y = wire.take();
            wire.reply(x, "ERROR");
            wire.reply(y, "ACK");
            assert failure(bad) instanceof VoltsSession.BrokerException;
            assert result(good).get("key").getAsString().equals("good");
            assert failure(session.receiveAsync("A", Duration.ofMillis(10))) instanceof TimeoutException;
            wire.frames.add("{\"op\":\"UPSERT\",\"sid\":\"A\"}");
            assert result(session.receiveAsync("A", WAIT)).get("op").getAsString().equals("UPSERT");
            var un = session.unsubscribeAsync("A", 7);
            var req = wire.take();
            assert req.get("epoch").getAsInt() == 7;
            wire.reply(req, "ACK");
            assert result(un).get("op").getAsString().equals("ACK");
        }
        assert wire.closes.get() == 1;
        var stalled = new Script();
        try (var session = new VoltsPipelinedSession(stalled, Duration.ofMillis(200))) {
            var inFlight = session.publishAsync("topic", "key", Map.of());
            var waiting = session.receiveAsync("B", WAIT);
            stalled.take();
            assert failure(inFlight) instanceof TimeoutException;
            assert failure(waiting) instanceof IOException;
        }
        var full = new Script();
        var session = new VoltsPipelinedSession(full, WAIT);
        var pool = Executors.newFixedThreadPool(8);
        try {
            var replies = new java.util.ArrayList<java.util.concurrent.Future<CompletionStage<JsonObject>>>();
            for (int i = 0; i < 256; i++) {
                String key = Integer.toString(i);
                replies.add(pool.submit(() -> session.publishAsync("x", key, Map.of())));
            }
            for (var f : replies) f.get(5, TimeUnit.SECONDS);
            assert failure(session.publishAsync("x", "overflow", Map.of())) instanceof IOException;
            full.gate.countDown();
            var ids = new HashSet<String>();
            for (int i = 0; i < 256; i++) {
                var sent = full.take();
                assert ids.add(sent.get("rid").getAsString());
                full.reply(sent, "ACK");
            }
            for (int i = 0; i < 256; i++) {
                assert result(replies.get(i).get()).get("key").getAsInt() == i;
            }
            var waiting = session.receiveAsync("A", WAIT);
            var waitingAck = session.publishAsync("x", "disconnect", Map.of());
            full.take();
            full.frames.add("malformed");
            assert failure(waitingAck) instanceof IOException;
            assert failure(waiting) instanceof IOException;
        } finally {
            pool.shutdownNow();
            session.close();
        }
        System.out.println("java_async_session_tests_ok");
    }
}
