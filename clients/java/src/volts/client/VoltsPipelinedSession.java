package volts.client;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.gson.Strictness;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * Pipelined Volts JSON session: one serialized writer, a background reader and a bounded
 * outstanding-command table. Interleaved subscription traffic is queued for
 * {@link #receive()} or matched to {@link #receiveAsync(String, Duration)}.
 * Do not use this handle together with {@link VoltsSession} on the same
 * socket. Legacy blocking {@link VoltsSession} wrappers remain available.
 */
public final class VoltsPipelinedSession implements AutoCloseable {
    private static final Gson JSON = new GsonBuilder().serializeNulls()
            .setStrictness(Strictness.STRICT).create();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final String PROTOCOL = "flux.json.v1";
    private static final int MAX_OUTSTANDING = 256;
    private static final int MAX_OUTSTANDING_CHARS = 4 * 1024 * 1024;
    private static final int MAX_DELIVERIES = 1024;
    private static final int MAX_DELIVERY_CHARS = 4 * 1024 * 1024;

    private final VoltsSession.Channel channel;
    private final Duration commandTimeout;
    // Only this lock protects registration, deadlines, delivery order and credits.
    // Transport calls and caller continuations must run outside it.
    private final Object state = new Object();
    private final Map<String, Command> pending = new HashMap<>();
    private final Map<String, Command> collectible = new HashMap<>();
    private final ArrayDeque<QueuedFrame> deliveries = new ArrayDeque<>();
    private final Map<String, Waiter> readers = new HashMap<>();
    private final HashSet<String> ownedStreams = new HashSet<>();
    private final ThreadPoolExecutor writer = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(MAX_OUTSTANDING), r -> daemon(r, "volts-pipeline-writer"));
    private final ScheduledThreadPoolExecutor timers = new ScheduledThreadPoolExecutor(1,
            r -> daemon(r, "volts-pipeline-deadlines"));
    private final Thread reader;
    private int outstandingChars;
    private int deliveryChars;
    private long sequence;
    private IOException failure;
    private JsonObject welcome;

    private static Thread daemon(Runnable task, String name) {
        var thread = new Thread(task, name);
        thread.setDaemon(true);
        return thread;
    }

    private static class Waiter {
        final CompletableFuture<JsonObject> result = new CompletableFuture<>();
        ScheduledFuture<?> expiry;
    }

    private static final class Reply extends Waiter {
        boolean sending;
    }

    private record QueuedFrame(JsonObject frame, int chars) {}
    private record Command(String rid, String expected, int chars, long deadline,
                           CompletableFuture<Void> sent, Reply reply) {}

    VoltsPipelinedSession(VoltsSession.Channel channel, Duration commandTimeout) {
        this.channel = Objects.requireNonNull(channel);
        if (commandTimeout.toNanos() <= 0) throw new IllegalArgumentException("Invalid timeout");
        this.commandTimeout = commandTimeout;
        timers.setRemoveOnCancelPolicy(true);
        reader = daemon(this::readFrames, "volts-pipeline-reader");
        reader.start();
    }

    /** Close this connection and open a new session without retrying uncertain writes. */
    public CompletionStage<VoltsPipelinedSession> reconnectAsync(URI uri, Duration timeout, String token) {
        close();
        return connectAsync(uri, timeout, token, 1, 0);
    }

    /** Open and negotiate on a background worker. The result owns the new session. */
    public static CompletionStage<VoltsPipelinedSession> connectAsync(URI uri, Duration timeout) {
        return connectAsync(uri, timeout, null, 1, 0);
    }

    public static CompletionStage<VoltsPipelinedSession> connectAsync(URI uri, Duration timeout,
            String token, int prefetchMessages, int prefetchChars) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return connect(uri, timeout, token, prefetchMessages, prefetchChars);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new java.util.concurrent.CompletionException(e);
            } catch (IOException | TimeoutException e) {
                throw new java.util.concurrent.CompletionException(e);
            }
        }).minimalCompletionStage();
    }

    /** Connect with HELLO/WELCOME using the default single-message prefetch window. */
    public static VoltsPipelinedSession connect(URI uri, Duration timeout)
            throws IOException, InterruptedException, TimeoutException {
        return connect(uri, timeout, null, 1, 0);
    }

    /** Connect with optional token and WebSocket receive prefetch (see {@link VoltsSession#connect}). */
    public static VoltsPipelinedSession connect(URI uri, Duration timeout, String token,
            int prefetchMessages, int prefetchChars)
            throws IOException, InterruptedException, TimeoutException {
        long deadline = System.nanoTime() + timeout.toNanos();
        int window = prefetchMessages < 1 ? 1 : prefetchMessages;
        var listener = new WebSocketChannel(window, prefetchChars);
        var opening = HTTP.newWebSocketBuilder().connectTimeout(timeout)
                .subprotocols(PROTOCOL).buildAsync(uri, listener);
        WebSocket socket;
        try {
            socket = WebSocketChannel.await(opening, deadline);
        } catch (TimeoutException | InterruptedException e) {
            opening.thenAccept(WebSocket::abort);
            throw e;
        }
        if (!PROTOCOL.equals(socket.getSubprotocol())) {
            socket.abort();
            throw new IOException("Expected " + PROTOCOL);
        }
        listener.socket = socket;
        var session = new VoltsPipelinedSession((VoltsSession.Channel) listener, timeout);
        var hello = command("HELLO", "client", "volts-java");
        hello.add("versions", JSON.toJsonTree(List.of(1)));
        if (token != null) hello.addProperty("token", token);
        try {
            session.welcome = session.submitBlocking(hello, "WELCOME",
                    Duration.ofNanos(deadline - System.nanoTime()));
        } catch (IOException | InterruptedException | TimeoutException | RuntimeException e) {
            session.close();
            throw e;
        }
        if (!new JsonPrimitive(1).equals(session.welcome.get("version"))) {
            session.close();
            throw new IOException("Expected Volts version 1");
        }
        return session;
    }

    public JsonObject welcome() {
        return welcome.deepCopy();
    }

    public JsonObject subscribe(String sid, String topic, String where)
            throws IOException, InterruptedException, TimeoutException {
        var request = command("SUBSCRIBE", "topic", topic);
        request.addProperty("sid", sid);
        request.addProperty("mode", "snapshot_live");
        if (where != null) request.addProperty("where", where);
        return submitBlocking(request, "ACCEPTED", commandTimeout);
    }

    public JsonObject publish(String topic, String key, Object data)
            throws IOException, InterruptedException, TimeoutException {
        var request = command("PUBLISH", "topic", topic);
        request.addProperty("key", key);
        request.add("data", JSON.toJsonTree(data));
        return submitBlocking(request, "ACK", commandTimeout);
    }

    public JsonObject unsubscribe(String sid, int epoch)
            throws IOException, InterruptedException, TimeoutException {
        var request = command("UNSUBSCRIBE", "sid", sid);
        request.addProperty("epoch", epoch);
        return submitBlocking(request, "ACK", commandTimeout);
    }

    /** Send and await ACK without blocking the calling thread on socket I/O. */
    public CompletionStage<JsonObject> publishAsync(String topic, String key, Object data) {
        var request = command("PUBLISH", "topic", topic);
        request.addProperty("key", key);
        request.add("data", JSON.toJsonTree(data));
        return requestAsync(request, "ACK");
    }

    public CompletionStage<JsonObject> subscribeAsync(String sid, String topic, String where) {
        var request = command("SUBSCRIBE", "topic", topic);
        request.addProperty("sid", sid);
        request.addProperty("mode", "snapshot_live");
        if (where != null) request.addProperty("where", where);
        return requestAsync(request, "ACCEPTED");
    }

    public CompletionStage<JsonObject> unsubscribeAsync(String sid, int epoch) {
        var request = command("UNSUBSCRIBE", "sid", sid);
        request.addProperty("epoch", epoch);
        return requestAsync(request, "ACK");
    }

    private static <T> CompletionStage<T> external(CompletableFuture<T> internal) {
        // Even exceptional completions are dispatched away from the reader and timer.
        return internal.handleAsync((value, error) -> {
            if (error != null) throw new java.util.concurrent.CompletionException(error);
            return value;
        }).minimalCompletionStage();
    }

    /** Queue a command or fail immediately if no credit is available. */
    public CompletionStage<JsonObject> requestAsync(JsonObject request, String expectedOp) {
        try {
            return external(enqueue(request, expectedOp, false, commandTimeout, false).reply.result);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return CompletableFuture.failedStage(e);
        } catch (IOException | TimeoutException e) {
            return CompletableFuture.failedStage(e);
        }
    }

    /** Submit a command, wait for transmission and collect it once with awaitReply. */
    public String submit(JsonObject request, String expectedOp)
            throws IOException, InterruptedException, TimeoutException {
        var cmd = enqueue(request, expectedOp, true, commandTimeout, true);
        try {
            await(cmd.sent, cmd.deadline);
            return cmd.rid;
        } catch (IOException | InterruptedException | TimeoutException e) {
            synchronized (state) {
                collectible.remove(cmd.rid);
                state.notifyAll();
            }
            terminate(e);
            throw e;
        }
    }

    public JsonObject awaitReply(String rid, Duration wait)
            throws IOException, InterruptedException, TimeoutException {
        Command cmd;
        synchronized (state) {
            cmd = collectible.remove(rid);
            state.notifyAll();
            if (cmd == null) throw new IOException("Unknown or completed request " + rid);
        }
        return await(cmd.reply.result, System.nanoTime() + wait.toNanos());
    }

    public JsonObject submitBlocking(JsonObject request, String expectedOp, Duration wait)
            throws IOException, InterruptedException, TimeoutException {
        var cmd = enqueue(request, expectedOp, false,
                wait.compareTo(commandTimeout) < 0 ? wait : commandTimeout, true);
        return await(cmd.reply.result, cmd.deadline);
    }

    private static <T> T await(CompletableFuture<T> f, long deadline)
            throws IOException, InterruptedException, TimeoutException {
        try {
            return f.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TimeoutException timeout) throw timeout;
            if (e.getCause() instanceof IOException io) throw io;
            throw new IOException(e.getCause());
        }
    }

    private Command enqueue(JsonObject request, String expected, boolean collect,
            Duration timeout, boolean waitForCredit)
            throws IOException, TimeoutException, InterruptedException {
        Objects.requireNonNull(expected);
        long deadline = System.nanoTime() + timeout.toNanos();
        synchronized (state) {
            checkOpen();
            String rid = Long.toString(++sequence);
            var copy = request.deepCopy();
            copy.addProperty("rid", rid);
            String wire = JSON.toJson(copy);
            if (wire.length() > MAX_OUTSTANDING_CHARS) {
                throw new IOException("Command exceeds entire window");
            }
            while (pending.size() >= MAX_OUTSTANDING || (collect && collectible.size() >= MAX_OUTSTANDING)
                    || wire.length() > MAX_OUTSTANDING_CHARS - outstandingChars) {
                if (!waitForCredit) throw new IOException("Command window full");
                long left = deadline - System.nanoTime();
                if (left <= 0) throw new TimeoutException("Command window full");
                TimeUnit.NANOSECONDS.timedWait(state, left);
                checkOpen();
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) throw new TimeoutException("Command deadline elapsed before admission");
            var cmd = new Command(rid, expected, wire.length(), deadline, new CompletableFuture<>(), new Reply());
            pending.put(rid, cmd);
            if (collect) collectible.put(rid, cmd);
            outstandingChars += cmd.chars;
            cmd.reply.expiry = timers.schedule(() -> expire(cmd), remaining, TimeUnit.NANOSECONDS);
            writer.execute(() -> send(cmd, wire));
            return cmd;
        }
    }

    private void send(Command cmd, String wire) {
        synchronized (state) {
            if (pending.get(cmd.rid) != cmd) return;
            cmd.reply.sending = true;
        }
        try {
            if (cmd.deadline - System.nanoTime() <= 0) {
                expire(cmd);
                return;
            }
            channel.send(wire, cmd.deadline);
            cmd.sent.complete(null);
        } catch (Exception e) {
            cmd.sent.completeExceptionally(e);
            terminate(e);
        }
    }

    private void expire(Command cmd) {
        synchronized (state) {
            if (pending.get(cmd.rid) != cmd) return;
            var error = new TimeoutException("Unknown outcome for rid " + cmd.rid);
            cmd.reply.result.completeExceptionally(error);
            cmd.sent.completeExceptionally(error);
            failLocked(error);
        }
        stopTransport();
    }

    /** Await the next frame for one sid. Only one read per sid may be pending. */
    public CompletionStage<JsonObject> receiveAsync(String sid, Duration wait) {
        return readFor(Objects.requireNonNull(sid), System.nanoTime() + wait.toNanos(), false);
    }

    /**
     * Read frames for an accepted sid. Demand counts frames, including boundaries.
     * Only one read is pending, and a slow subscriber uses the bounded session inbox.
     * Cancellation releases local ownership. Use unsubscribeAsync to end the broker feed.
     */
    public Flow.Publisher<JsonObject> deliveries(String sid, Duration wait) {
        Objects.requireNonNull(sid);
        long timeout = wait.toNanos();
        if (sid.isBlank() || timeout <= 0) throw new IllegalArgumentException("Expected sid and positive timeout");
        return target -> {
            Objects.requireNonNull(target);
            boolean admitted;
            synchronized (state) {
                admitted = failure == null && !readers.containsKey(sid)
                        && ownedStreams.size() < MAX_DELIVERIES && ownedStreams.add(sid);
            }
            if (!admitted) {
                target.onSubscribe(new Flow.Subscription() {
                    public void request(long count) {}
                    public void cancel() {}
                });
                target.onError(new IOException("Subscription reader unavailable"));
                return;
            }
            var stream = new DeliveryReader(sid, timeout, target);
            try {
                target.onSubscribe(stream);
            } catch (RuntimeException error) {
                stream.cancel();
                throw error;
            }
            stream.start();
        };
    }

    private final class DeliveryReader implements Flow.Subscription {
        private final String sid;
        private final long timeout;
        private final Flow.Subscriber<? super JsonObject> target;
        private long demand;
        private boolean active, stopped, invalid;

        DeliveryReader(String sid, long timeout, Flow.Subscriber<? super JsonObject> target) {
            this.sid = sid;
            this.timeout = timeout;
            this.target = target;
        }

        synchronized void start() {
            active = true;
            advance();
        }

        @Override public synchronized void request(long count) {
            if (stopped) return;
            if (count <= 0) {
                invalid = true;
                synchronized (state) {
                    var waiter = readers.remove(sid);
                    if (waiter != null) {
                        waiter.expiry.cancel(false);
                        waiter.result.completeExceptionally(new IllegalArgumentException("Expected positive demand"));
                    }
                }
            } else {
                demand = count > Long.MAX_VALUE - demand ? Long.MAX_VALUE : demand + count;
            }
            advance();
        }

        @Override public synchronized void cancel() {
            if (stopped) return;
            stopped = true;
            synchronized (state) {
                ownedStreams.remove(sid);
                var waiter = readers.remove(sid);
                if (waiter != null) {
                    waiter.expiry.cancel(false);
                    waiter.result.cancel(false);
                }
                state.notifyAll();
            }
        }

        private void advance() {
            if (!active || stopped) return;
            if (invalid) {
                cancel();
                CompletableFuture.runAsync(() -> target.onError(new IllegalArgumentException("Expected positive demand")));
            } else if (demand > 0) {
                active = false;
                --demand;
                readFor(sid, System.nanoTime() + timeout, true).whenCompleteAsync(this::deliver);
            }
        }

        private void deliver(JsonObject frame, Throwable failure) {
            synchronized (this) {
                if (stopped) return;
                if (invalid) failure = new IllegalArgumentException("Expected positive demand");
                if (failure != null) cancel();
            }
            if (failure != null) {
                target.onError(failure);
                return;
            }
            try {
                target.onNext(frame);
            } catch (RuntimeException error) {
                cancel();
                return;
            }
            synchronized (this) {
                if (stopped) return;
                if (!"END".equals(stringField(frame, "op"))) {
                    start();
                    return;
                }
                cancel();
            }
            target.onComplete();
        }
    }

    private CompletionStage<JsonObject> readFor(String sid, long deadline, boolean owner) {
        synchronized (state) {
            if (!owner && ownedStreams.contains(sid)) {
                return CompletableFuture.failedStage(new IOException("Stream owns sid " + sid));
            }
            long nanos = deadline - System.nanoTime();
            if (failure != null) return CompletableFuture.failedStage(failure);
            if (nanos <= 0) return CompletableFuture.failedStage(new TimeoutException("Deadline elapsed"));
            var it = deliveries.iterator();
            while (it.hasNext()) {
                var entry = it.next();
                if (sid.equals(stringField(entry.frame, "sid"))) {
                    it.remove();
                    deliveryChars -= entry.chars;
                    return CompletableFuture.completedStage(entry.frame);
                }
            }
            if (readers.size() >= MAX_DELIVERIES || readers.containsKey(sid)) {
                return CompletableFuture.failedStage(new IOException("Subscription reader unavailable"));
            }
            Waiter w = new Waiter();
            readers.put(sid, w);
            w.expiry = timers.schedule(() -> {
                synchronized (state) {
                    if (readers.remove(sid, w)) {
                        w.result.completeExceptionally(new TimeoutException("No delivery for sid " + sid));
                    }
                }
            }, nanos, TimeUnit.NANOSECONDS);
            return external(w.result);
        }
    }

    /**
     * Consume a fresh subscription's snapshot one ROWS page at a time. The callback
     * runs off the reader. It must return promptly and only stage provisional rows.
     * The returned SNAPSHOT_END confirms the cut and count. Discard partial results
     * and subscribe again on failure. Do not mix with a shared receive loop.
     */
    public CompletionStage<JsonObject> readSnapshotAsync(String sid, int epoch, Duration wait,
            Consumer<com.google.gson.JsonArray> sink) {
        Objects.requireNonNull(sid);
        Objects.requireNonNull(sink);
        long deadline = System.nanoTime() + wait.toNanos();
        synchronized (state) {
            if (failure != null) return CompletableFuture.failedStage(failure);
            if (readers.containsKey(sid) || ownedStreams.size() >= MAX_DELIVERIES || !ownedStreams.add(sid)) {
                return CompletableFuture.failedStage(new IOException("Subscription reader unavailable"));
            }
        }
        var finished = new CompletableFuture<JsonObject>();
        class Cursor {
            JsonObject cut;
            long count;
            long sequence = 1;

            void advance() {
                readFor(sid, deadline, true).whenCompleteAsync((frame, error) -> {
                    if (error != null) {
                        finished.completeExceptionally(error);
                        return;
                    }
                    try {
                        if (deadline - System.nanoTime() <= 0) throw new TimeoutException("Snapshot expired");
                        if (!new JsonPrimitive(epoch).equals(frame.get("epoch"))
                                || !Long.toString(sequence++).equals(stringField(frame, "dseq"))) {
                            throw new IOException("Snapshot epoch or sequence mismatch for " + sid);
                        }
                        String op = stringField(frame, "op");
                        if (cut == null && "SNAPSHOT_BEGIN".equals(op)
                                && frame.has("cut") && frame.get("cut").isJsonObject()) {
                            cut = frame.getAsJsonObject("cut");
                        } else if (cut != null && "ROWS".equals(op)
                                && frame.has("rows") && frame.get("rows").isJsonArray()) {
                            var rows = frame.getAsJsonArray("rows");
                            count = Math.addExact(count, rows.size());
                            sink.accept(rows);
                        } else if (cut != null && "SNAPSHOT_END".equals(op)
                                && cut.equals(frame.get("cut"))
                                && Long.toString(count).equals(stringField(frame, "count"))) {
                            finished.complete(frame);
                            return;
                        } else {
                            throw new IOException("Unexpected or incomplete snapshot for " + sid);
                        }
                        advance();
                    } catch (Throwable e) {
                        finished.completeExceptionally(e);
                    }
                });
            }
        }
        var result = finished.whenComplete((frame, error) -> {
            synchronized (state) {
                ownedStreams.remove(sid);
                state.notifyAll();
            }
        });
        new Cursor().advance();
        return result.minimalCompletionStage();
    }

    public JsonObject receive() throws IOException, InterruptedException, TimeoutException {
        return receive(commandTimeout);
    }

    public JsonObject receive(Duration wait)
            throws IOException, InterruptedException, TimeoutException {
        long deadline = System.nanoTime() + wait.toNanos();
        synchronized (state) {
            while (true) {
                checkOpen();
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) throw new TimeoutException("No Volts delivery before deadline");
                var it = deliveries.iterator();
                while (it.hasNext()) {
                    var queued = it.next();
                    if (ownedStreams.contains(stringField(queued.frame, "sid"))) continue;
                    it.remove();
                    deliveryChars -= queued.chars;
                    return queued.frame;
                }
                TimeUnit.NANOSECONDS.timedWait(state, remaining);
            }
        }
    }

    private void readFrames() {
        try {
            while (true) {
                synchronized (state) { checkOpen(); }
                String text;
                try {
                    text = channel.read(System.nanoTime() + TimeUnit.SECONDS.toNanos(1));
                } catch (TimeoutException ignored) {
                    continue;
                }
                try {
                    route(VoltsSession.parse(text), text.length(), null);
                } catch (VoltsSession.BrokerException e) {
                    route(e.frame, text.length(), e);
                }
            }
        } catch (Exception e) {
            terminate(e);
        }
    }

    private static String stringField(JsonObject frame, String name) {
        var value = frame.get(name);
        return value != null && value.isJsonPrimitive() && value.getAsJsonPrimitive().isString()
                ? value.getAsString() : null;
    }

    private void route(JsonObject frame, int chars, VoltsSession.BrokerException error) throws IOException {
        synchronized (state) {
            checkOpen();
            String rid = stringField(frame, "rid");
            Command cmd = pending.get(rid);
            if (cmd != null && (error != null || cmd.expected.equals(stringField(frame, "op")))) {
                if (!cmd.reply.sending) throw new IOException("Reply before send for rid " + rid);
                if (cmd.deadline - System.nanoTime() <= 0) {
                    var late = new TimeoutException("Late reply for rid " + rid);
                    cmd.reply.result.completeExceptionally(late);
                    throw new IOException(late);
                }
                pending.remove(rid);
                outstandingChars -= cmd.chars;
                state.notifyAll();
                cmd.reply.expiry.cancel(false);
                cmd.sent.complete(null);
                if (error == null) cmd.reply.result.complete(frame);
                else cmd.reply.result.completeExceptionally(error);
                return;
            }
            if (error != null) throw error;
            Waiter w = readers.remove(stringField(frame, "sid"));
            if (w != null) {
                w.expiry.cancel(false);
                w.result.complete(frame);
                return;
            }
            if (deliveries.size() >= MAX_DELIVERIES || chars > MAX_DELIVERY_CHARS - deliveryChars) {
                throw new IOException("Volts inbox full, resubscribe for a fresh snapshot");
            }
            deliveries.add(new QueuedFrame(frame, chars));
            deliveryChars += chars;
            state.notifyAll();
        }
    }

    private void failLocked(Exception error) {
        failure = error instanceof IOException io ? io : new IOException(error);
        for (var cmd : pending.values()) {
            var cause = new IOException("Unknown outcome for rid " + cmd.rid, failure);
            cmd.sent.completeExceptionally(cause);
            cmd.reply.result.completeExceptionally(cause);
        }
        for (var w : readers.values()) w.result.completeExceptionally(failure);
        readers.clear();
        pending.clear();
        deliveries.clear();
        outstandingChars = deliveryChars = 0;
        state.notifyAll();
    }

    private void terminate(Exception error) {
        synchronized (state) {
            if (failure != null) return;
            failLocked(error);
        }
        stopTransport();
    }

    private void stopTransport() {
        timers.shutdownNow();
        writer.shutdownNow();
        channel.close();
        if (Thread.currentThread() != reader) reader.interrupt();
    }

    private static JsonObject command(String op, String name, String value) {
        return JSON.toJsonTree(Map.of("op", op, name, value)).getAsJsonObject();
    }

    private void checkOpen() throws IOException {
        if (failure != null) throw failure;
    }

    @Override public void close() {
        terminate(new IOException("Volts pipelined session closed"));
    }
}
