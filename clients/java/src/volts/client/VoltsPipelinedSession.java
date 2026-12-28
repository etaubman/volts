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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Pipelined Volts JSON session: one serialized writer, a background reader and a bounded
 * outstanding-command table. Interleaved subscription traffic is queued for
 * {@link #receive()}. Do not use this handle together with {@link VoltsSession} on the same
 * socket. Legacy blocking {@link VoltsSession} wrappers remain available.
 */
public final class VoltsPipelinedSession implements AutoCloseable {
    private static final Gson JSON = new GsonBuilder().serializeNulls()
            .setStrictness(Strictness.STRICT).create();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final String PROTOCOL = "flux.json.v1";
    private static final int MAX_OUTSTANDING = 256;
    private static final int MAX_OUTSTANDING_BYTES = 4 * 1024 * 1024;
    private static final int MAX_DELIVERIES = 1024;
    private static final int MAX_DELIVERY_CHARS = 4 * 1024 * 1024;

    private final VoltsSession.Channel channel;
    private final Duration commandTimeout;
    private final Object sendLock = new Object();
    private final ConcurrentHashMap<String, PendingReply> outstanding = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletableFuture<JsonObject>> replyFutures =
            new ConcurrentHashMap<>();
    private final ArrayDeque<QueuedFrame> deliveries = new ArrayDeque<>();
    private int deliveryChars;
    private int outstandingBytes;
    private JsonObject welcome;
    private long sequence;
    private volatile boolean closed;
    private Thread reader;
    private IOException readerFailure;

    private static final class PendingReply {
        final String expectedOp;
        final CompletableFuture<JsonObject> future;
        final long deadlineNanos;
        final int wireChars;

        PendingReply(String expectedOp, long deadlineNanos, int wireChars,
                CompletableFuture<JsonObject> future) {
            this.expectedOp = expectedOp;
            this.deadlineNanos = deadlineNanos;
            this.wireChars = wireChars;
            this.future = future;
        }
    }

    private static final class QueuedFrame {
        final JsonObject frame;
        final int chars;

        QueuedFrame(JsonObject frame, int chars) {
            this.frame = frame;
            this.chars = chars;
        }
    }

    VoltsPipelinedSession(VoltsSession.Channel channel, Duration commandTimeout) {
        this.channel = channel;
        this.commandTimeout = commandTimeout;
        startReader();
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
        int window = prefetchMessages < 1 ? 1 : prefetchMessages;
        var listener = new WebSocketChannel(window, prefetchChars);
        var opening = HTTP.newWebSocketBuilder().connectTimeout(timeout)
                .subprotocols(PROTOCOL).buildAsync(uri, listener);
        WebSocket socket;
        try {
            socket = WebSocketChannel.await(opening, System.nanoTime() + timeout.toNanos());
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
        session.welcome = session.submitBlocking(hello, "WELCOME", timeout);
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

    /**
     * Submit a command without waiting for its reply. Returns when the frame is on the wire.
     * Collect the reply with {@link #awaitReply(String, Duration)} or {@link #receive()}.
     */
    public String submit(JsonObject request, String expectedOp)
            throws IOException, InterruptedException, TimeoutException {
        ensureOpen();
        long deadline = System.nanoTime() + commandTimeout.toNanos();
        request.addProperty("rid", Long.toString(++sequence));
        String rid = request.get("rid").getAsString();
        String wire = JSON.toJson(request);
        CompletableFuture<JsonObject> reply = new CompletableFuture<>();
        PendingReply pending = new PendingReply(expectedOp, deadline, wire.length(), reply);
        synchronized (sendLock) {
            waitForCredit(wire.length(), deadline);
            if (outstanding.putIfAbsent(rid, pending) != null) {
                throw new IOException("Duplicate request id");
            }
            replyFutures.put(rid, reply);
            outstandingBytes += wire.length();
            try {
                channel.send(wire, deadline);
            } catch (IOException | InterruptedException | TimeoutException e) {
                releasePending(rid, pending);
                failSession(e);
                throw e;
            }
        }
        return rid;
    }

    public JsonObject submitBlocking(JsonObject request, String expectedOp, Duration wait)
            throws IOException, InterruptedException, TimeoutException {
        String rid = submit(request, expectedOp);
        return awaitReply(rid, wait);
    }

    public JsonObject awaitReply(String rid, Duration wait)
            throws IOException, InterruptedException, TimeoutException {
        ensureOpen();
        CompletableFuture<JsonObject> future = replyFutures.remove(rid);
        if (future == null) throw new IOException("Unknown or completed request " + rid);
        long remaining = wait.toNanos();
        try {
            return future.get(remaining, TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof VoltsSession.BrokerException bro) throw bro;
            if (cause instanceof IOException io) throw io;
            throw new IOException(cause);
        } catch (TimeoutException e) {
            throw new TimeoutException("No reply for rid " + rid + " before deadline");
        }
    }

    public JsonObject receive() throws IOException, InterruptedException, TimeoutException {
        return receive(commandTimeout);
    }

    public JsonObject receive(Duration wait)
            throws IOException, InterruptedException, TimeoutException {
        ensureOpen();
        if (wait.isNegative() || wait.isZero()) throw new TimeoutException("Deadline elapsed");
        synchronized (deliveries) {
            if (!deliveries.isEmpty()) {
                QueuedFrame queued = deliveries.remove();
                deliveryChars -= queued.chars;
                return queued.frame.deepCopy();
            }
        }
        long deadline = System.nanoTime() + wait.toNanos();
        while (System.nanoTime() < deadline) {
            synchronized (deliveries) {
                if (!deliveries.isEmpty()) {
                    QueuedFrame queued = deliveries.remove();
                    deliveryChars -= queued.chars;
                    return queued.frame.deepCopy();
                }
            }
            Thread.sleep(Math.min(2, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
        }
        throw new TimeoutException("No Volts delivery before deadline");
    }

    private void waitForCredit(int bytes, long deadline)
            throws IOException, InterruptedException, TimeoutException {
        while (outstanding.size() >= MAX_OUTSTANDING
                || (outstandingBytes + bytes > MAX_OUTSTANDING_BYTES && !outstanding.isEmpty())) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) throw new TimeoutException("Outstanding command window full");
            sendLock.wait(Math.min(remaining / 1_000_000, 10));
            checkReader();
        }
    }

    private void releasePending(String rid, PendingReply pending) {
        synchronized (sendLock) {
            if (outstanding.remove(rid, pending)) {
                outstandingBytes -= pending.wireChars;
                sendLock.notifyAll();
            }
        }
    }

    private void startReader() {
        var thread = new Thread(() -> {
            try {
                while (!closed) {
                    long deadline = nextReadDeadline();
                    String text;
                    try {
                        text = channel.read(deadline);
                    } catch (TimeoutException e) {
                        continue;
                    }
                    JsonObject frame;
                    try {
                        frame = VoltsSession.parse(text);
                    } catch (IOException parseError) {
                        failSession(parseError);
                        return;
                    }
                    routeFrame(text, frame);
                }
            } catch (IOException | InterruptedException e) {
                failSession(e);
            }
        }, "volts-pipeline-reader");
        thread.setDaemon(true);
        thread.start();
        reader = thread;
    }

    private long nextReadDeadline() {
        long min = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        for (PendingReply p : outstanding.values()) min = Math.min(min, p.deadlineNanos);
        return min;
    }

    private void routeFrame(String text, JsonObject frame) {
        String rid = frame.has("rid") && frame.get("rid").isJsonPrimitive()
                ? frame.get("rid").getAsString() : null;
        String op = frame.get("op").getAsString();
        if (rid != null) {
            PendingReply pending = outstanding.get(rid);
            if (pending != null && pending.expectedOp.equals(op)) {
                releasePending(rid, pending);
                pending.future.complete(frame);
                return;
            }
        }
        synchronized (deliveries) {
            if (deliveries.size() >= MAX_DELIVERIES
                    || deliveryChars + text.length() > MAX_DELIVERY_CHARS) {
                failSession(new IOException("Volts inbox full, resubscribe for a fresh snapshot"));
                return;
            }
            deliveries.add(new QueuedFrame(frame, text.length()));
            deliveryChars += text.length();
        }
    }

    private void failSession(Exception error) {
        if (closed) return;
        closed = true;
        readerFailure = error instanceof IOException io ? io : new IOException(error);
        IOException notify = readerFailure;
        for (PendingReply p : outstanding.values()) {
            p.future.completeExceptionally(new IOException(
                    "Session closed with unknown outcome for outstanding command", notify));
        }
        outstanding.clear();
        outstandingBytes = 0;
        synchronized (sendLock) {
            sendLock.notifyAll();
        }
        channel.close();
    }

    private void checkReader() throws IOException {
        if (readerFailure != null) throw readerFailure;
    }

    private static JsonObject command(String op, String name, String value) {
        return JSON.toJsonTree(Map.of("op", op, name, value)).getAsJsonObject();
    }

    private void ensureOpen() throws IOException {
        if (closed) throw new IOException("Volts pipelined session closed");
        checkReader();
    }

    @Override public void close() {
        if (!closed) {
            closed = true;
            for (PendingReply p : outstanding.values()) {
                p.future.completeExceptionally(new IOException(
                        "Session closed with unknown outcome for outstanding command"));
            }
            outstanding.clear();
            channel.close();
            if (reader != null) {
                try {
                    reader.join(1000);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }
}