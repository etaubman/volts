package volts.client;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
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
import java.util.concurrent.TimeoutException;

/**
 * A blocking Volts JSON session for one caller at a time. Use try-with-resources.
 * Commands read their own replies and queue interleaved deliveries for
 * {@link #receive()}. Drain those events between requests.
 *
 * <p>For pipelined commands on one connection, use {@link VoltsPipelinedSession}.
 *
 * <p>A broker error, transport failure, inbox overflow or in-flight timeout
 * closes the session. Open a fresh connection and rebuild affected views.
 * A timed-out write may already have committed.
 */
public final class VoltsSession implements AutoCloseable {
    private static final Gson JSON = new GsonBuilder().serializeNulls()
            .setStrictness(Strictness.STRICT).create();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final String PROTOCOL = "flux.json.v1";
    private final Channel channel;
    private final Duration timeout;
    private static final class QueuedFrame {
        final JsonObject frame;
        final int chars;

        QueuedFrame(JsonObject frame, int chars) {
            this.frame = frame;
            this.chars = chars;
        }
    }

    private final ArrayDeque<QueuedFrame> pending = new ArrayDeque<>();
    private JsonObject welcome;
    private int pendingChars;
    private long sequence;
    private boolean closed;

    interface Channel {
        void send(String text, long deadline) throws IOException, InterruptedException, TimeoutException;
        String read(long deadline) throws IOException, InterruptedException, TimeoutException;
        void close();
    }

    VoltsSession(Channel channel, Duration timeout) {
        this.channel = channel;
        this.timeout = timeout;
    }

    /** Open an anonymous session and validate the negotiated version. */
    public static VoltsSession connect(URI uri, Duration timeout)
            throws IOException, InterruptedException, TimeoutException {
        return connect(uri, timeout, null);
    }

    /**
     * Negotiate the WebSocket subprotocol and complete HELLO before returning.
     * Pass a null token for anonymous access. Use a secure WebSocket for credentials.
     * Connection setup and each command have separate timeout budgets.
     */
    public static VoltsSession connect(URI uri, Duration timeout, String token)
            throws IOException, InterruptedException, TimeoutException {
        return connect(uri, timeout, token, 1, 0);
    }

    /**
     * Like {@link #connect(URI, Duration, String)} with an optional WebSocket receive prefetch
     * window. {@code prefetchMessages} is the number of complete messages to read ahead; zero is
     * treated as one. When {@code prefetchChars} is positive, prefetch stops when queued UTF-16
     * code units would exceed that budget.
     */
    public static VoltsSession connect(URI uri, Duration timeout, String token,
            int prefetchMessages, int prefetchChars)
            throws IOException, InterruptedException, TimeoutException {
        return open(uri,timeout,token,prefetchMessages,prefetchChars,false,false);
    }

    /** Negotiate data reads. Inspect the extension registry before sending a command. */
    public static VoltsSession connectDx(URI uri, Duration timeout, String token)
            throws IOException, InterruptedException, TimeoutException {
        return open(uri,timeout,token,1,0,true,false);
    }

    /** Require version 1 changefeeds, including on each fresh connection. */
    public static VoltsSession connectStreams(URI uri, Duration timeout, String token)
            throws IOException, InterruptedException, TimeoutException {
        return open(uri, timeout, token, 1, 0, true, true);
    }

    private static VoltsSession open(URI uri, Duration timeout, String token,
            int prefetchMessages, int prefetchChars, boolean dx, boolean streams)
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
        var session = new VoltsSession(listener, timeout);
        var hello = command("HELLO", "client", "volts-java");
        hello.add("versions", JSON.toJsonTree(List.of(1)));
        if (dx) hello.add("capabilities", JSON.toJsonTree(List.of("dx_extensions_v1","dx_read_v1","dx_query_v1")));
        if (streams) hello.getAsJsonArray("capabilities").add("dx_changefeed_v1");
        if (token != null) hello.addProperty("token", token);
        session.welcome = session.request(hello, "WELCOME");
        if (!new JsonPrimitive(1).equals(session.welcome.get("version"))) {
            session.close();
            throw new IOException("Expected Volts version 1");
        }
        if (streams && !session.supports("dx_changefeed_v1")) {
            session.close();
            throw new IOException("UNSUPPORTED_CAPABILITY");
        }
        return session;
    }

    /** Submit a command with a caller-owned rid. Drain all replies with receiveFrame. */
    public void sendFrame(JsonObject frame) throws IOException, InterruptedException, TimeoutException {
        ensureOpen();
        var rid = frame.get("rid");
        if (rid == null || !rid.isJsonPrimitive() || !rid.getAsJsonPrimitive().isString()
                || rid.getAsString().isEmpty()) throw new IllegalArgumentException("Missing rid");
        try {
            channel.send(JSON.toJson(frame), System.nanoTime() + timeout.toNanos());
        } catch (IOException | InterruptedException | TimeoutException error) {
            close();
            throw error;
        }
    }

    /** Consume one delivery or reply. A refusal retains its BrokerException.frame and
     * leaves later batch outcomes readable on a live socket. */
    public JsonObject receiveFrame() throws IOException, InterruptedException, TimeoutException {
        return receive(timeout, true);
    }

    /** Broker session metadata and negotiated limits. */
    public JsonObject welcome() {
        return welcome.deepCopy();
    }

    public boolean supports(String name) {
        if (!welcome.has("extensions") || !welcome.get("extensions").isJsonObject()) return false;
        var extensions = welcome.getAsJsonObject("extensions");
        return extensions.has(name) && extensions.get(name).isJsonObject()
            && new JsonPrimitive(1).equals(extensions.getAsJsonObject(name).get("version"));
    }

    public <T> Topic<T> topic(String name, Class<T> type) {
        return new Topic<>(this, name, data -> JSON.fromJson(data, type));
    }

    JsonObject readCommand(String capability, String op, String expected, JsonObject fields)
            throws IOException, InterruptedException, TimeoutException {
        if (!supports(capability)) throw new IOException("UNSUPPORTED_CAPABILITY");
        var frame = fields.deepCopy();
        frame.addProperty("op", op);
        return request(frame, expected);
    }

    /**
     * Start a snapshot followed by live changes. Choose a unique {@code sid}
     * and pass a null filter to match every row. Keep the {@code epoch} from
     * ACCEPTED for {@link #unsubscribe(String, int)}. Collect every ROWS batch
     * for this subscription through SNAPSHOT_END using {@link #receive()}.
     */
    public JsonObject subscribe(String sid, String topic, String where)
            throws IOException, InterruptedException, TimeoutException {
        var request = command("SUBSCRIBE", "topic", topic);
        request.addProperty("sid", sid);
        request.addProperty("mode", "snapshot_live");
        if (where != null) request.addProperty("where", where);
        return request(request, "ACCEPTED");
    }

    /**
     * Serialize a full document with Gson and wait for its ACK. The response's
     * {@code offset} identifies the commit and {@code achieved} reports durability.
     * Earlier deliveries remain queued for the next receive.
     */
    public JsonObject publish(String topic, String key, Object data)
            throws IOException, InterruptedException, TimeoutException {
        var request = command("PUBLISH", "topic", topic);
        request.addProperty("key", key);
        request.add("data", JSON.toJsonTree(data));
        return request(request, "ACK");
    }

    /** Stop one subscription generation. Its END can still be waiting in the inbox. */
    public JsonObject unsubscribe(String sid, int epoch)
            throws IOException, InterruptedException, TimeoutException {
        var request = command("UNSUBSCRIBE", "sid", sid);
        request.addProperty("epoch", epoch);
        return request(request, "ACK");
    }

    /** Read the oldest queued frame or wait up to the configured timeout. */
    public JsonObject receive() throws IOException, InterruptedException, TimeoutException {
        return receive(timeout);
    }

    /**
     * Read one frame using a positive wait duration. In a multi-frame loop,
     * pass the remaining time to enforce a shared deadline. An expired budget
     * fails before consuming a queued frame.
     */
    public JsonObject receive(Duration wait) throws IOException, InterruptedException, TimeoutException {
        return receive(wait, false);
    }

    private JsonObject receive(Duration wait, boolean keepRefusals)
            throws IOException, InterruptedException, TimeoutException {
        ensureOpen();
        if (wait.isNegative() || wait.isZero()) throw new TimeoutException("Deadline elapsed");
        if (!pending.isEmpty()) {
            QueuedFrame queued = pending.remove();
            pendingChars -= queued.chars;
            return queued.frame.deepCopy();
        }
        try {
            String text = channel.read(System.nanoTime() + wait.toNanos());
            return parse(text);
        } catch (BrokerException error) {
            if (!keepRefusals) close();
            throw error;
        } catch (IOException | InterruptedException | TimeoutException error) {
            close();
            throw error;
        }
    }

    private static JsonObject command(String op, String name, String value) {
        return JSON.toJsonTree(Map.of("op", op, name, value)).getAsJsonObject();
    }

    private JsonObject request(JsonObject request, String expected)
            throws IOException, InterruptedException, TimeoutException {
        ensureOpen();
        long deadline = System.nanoTime() + timeout.toNanos();
        request.addProperty("rid", Long.toString(++sequence));
        String wire = JSON.toJson(request);
        try {
            channel.send(wire, deadline);
            while (true) {
                String text = channel.read(deadline);
                JsonObject frame = parse(text);
                if (request.get("rid").equals(frame.get("rid"))
                        && expected.equals(frame.get("op").getAsString())) return frame;
                if (pending.size() >= 1024 || pendingChars + text.length() > 4 * 1024 * 1024) {
                    throw new IOException("Volts inbox full, resubscribe for a fresh snapshot");
                }
                pending.add(new QueuedFrame(frame, text.length()));
                pendingChars += text.length();
            }
        } catch (IOException | InterruptedException | TimeoutException error) {
            close();
            throw error;
        }
    }

    static JsonObject parse(String text) throws IOException {
        JsonObject frame;
        try {
            frame = JSON.fromJson(text, JsonObject.class);
        } catch (JsonParseException error) {
            throw new IOException("Malformed Volts frame", error);
        }
        if (frame == null || !frame.has("op") || !frame.get("op").isJsonPrimitive()
                || !frame.getAsJsonPrimitive("op").isString()) {
            throw new IOException("Missing Volts operation");
        }
        if ("ERROR".equals(frame.get("op").getAsString())) throw new BrokerException(frame);
        return frame;
    }

    /** A broker ERROR. Inspect {@link #frame} for the code and request context. */
    public static final class BrokerException extends IOException {
        private static final long serialVersionUID = 1L;
        public final JsonObject frame;

        BrokerException(JsonObject frame) {
            super("Broker error " + frame.get("code") + " (rid " + frame.get("rid") + ")");
            this.frame = frame;
        }
    }

    private void ensureOpen() throws IOException {
        if (closed) throw new IOException("Volts session closed");
    }

    @Override public void close() {
        if (!closed) {
            closed = true;
            channel.close();
        }
    }
}