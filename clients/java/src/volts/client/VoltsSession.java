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

/** A single-caller, blocking flux.json.v1 session. Close after use or on failure. */
public final class VoltsSession implements AutoCloseable {
    private static final Gson JSON = new GsonBuilder().serializeNulls()
            .setStrictness(Strictness.STRICT).create();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final String PROTOCOL = "flux.json.v1";
    private final Channel channel;
    private final Duration timeout;
    private final ArrayDeque<String> pending = new ArrayDeque<>();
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

    public static VoltsSession connect(URI uri, Duration timeout)
            throws IOException, InterruptedException, TimeoutException {
        return connect(uri, timeout, null);
    }

    /** Negotiate the WebSocket subprotocol and complete HELLO before returning. */
    public static VoltsSession connect(URI uri, Duration timeout, String token)
            throws IOException, InterruptedException, TimeoutException {
        var listener = new WebSocketChannel();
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
        if (token != null) hello.addProperty("token", token);
        session.welcome = session.request(hello, "WELCOME");
        if (!new JsonPrimitive(1).equals(session.welcome.get("version"))) {
            session.close();
            throw new IOException("Expected Volts version 1");
        }
        return session;
    }

    /** Broker session metadata and negotiated limits. */
    public JsonObject welcome() {
        return welcome.deepCopy();
    }

    /** Return ACCEPTED. Read the snapshot and subsequent updates with receive(). */
    public JsonObject subscribe(String sid, String topic, String where)
            throws IOException, InterruptedException, TimeoutException {
        var request = command("SUBSCRIBE", "topic", topic);
        request.addProperty("sid", sid);
        request.addProperty("mode", "snapshot_live");
        if (where != null) request.addProperty("where", where);
        return request(request, "ACCEPTED");
    }

    public JsonObject publish(String topic, String key, Object data)
            throws IOException, InterruptedException, TimeoutException {
        var request = command("PUBLISH", "topic", topic);
        request.addProperty("key", key);
        request.add("data", JSON.toJsonTree(data));
        return request(request, "ACK");
    }

    public JsonObject unsubscribe(String sid, int epoch)
            throws IOException, InterruptedException, TimeoutException {
        var request = command("UNSUBSCRIBE", "sid", sid);
        request.addProperty("epoch", epoch);
        return request(request, "ACK");
    }

    public JsonObject receive() throws IOException, InterruptedException, TimeoutException {
        return receive(timeout);
    }

    /** Read the oldest frame, including updates that arrived before a request's ACK. */
    public JsonObject receive(Duration wait) throws IOException, InterruptedException, TimeoutException {
        ensureOpen();
        if (wait.isNegative() || wait.isZero()) throw new TimeoutException("Deadline elapsed");
        if (!pending.isEmpty()) {
            String text = pending.remove();
            pendingChars -= text.length();
            return parse(text);
        }
        try {
            return parse(channel.read(System.nanoTime() + wait.toNanos()));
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
        try {
            channel.send(JSON.toJson(request), deadline);
            while (true) {
                String text = channel.read(deadline);
                JsonObject frame = parse(text);
                if (request.get("rid").equals(frame.get("rid"))
                        && expected.equals(frame.get("op").getAsString())) return frame;
                if (pending.size() >= 1024 || pendingChars + text.length() > 4 * 1024 * 1024) {
                    throw new IOException("Volts inbox full, resubscribe for a fresh snapshot");
                }
                pending.add(text);
                pendingChars += text.length();
            }
        } catch (IOException | InterruptedException | TimeoutException error) {
            close();
            throw error;
        }
    }

    private static JsonObject parse(String text) throws IOException {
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
