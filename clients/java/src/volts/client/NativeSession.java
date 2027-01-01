package volts.client;

import com.google.gson.JsonObject;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import volts.wire.NativeWire;
import volts.wire.NativeWire.Floor;
import volts.wire.NativeWire.Row;
import volts.wire.StrictJson;

/**
 * Opt-in native WebSocket session settings. Open a new typed handle to reconnect.
 * One outstanding operation per connection. No automatic fallback or write retry.
 * A timeout, interruption or I/O error after sending can leave a write committed.
 * Reconcile on a fresh publisher with the same producer tuple and bytes.
 */
public final class NativeSession {
    public enum Profile {
        SBE("flux.sbe.v1"), PROTOBUF("flux.protobuf.v1");
        final String protocol;
        Profile(String protocol) { this.protocol = protocol; }
    }
    /** Approved identity for the independent volts.sbe.v1 profile. */
    public record FixedLayout(String manifestHash, int schemaId, int templateId, int version, int blockLength) {
        void validate(byte[] body) throws IOException {
            if (body.length == 0) return;
            check(body.length == 8 + blockLength && blockLength > 0);
            ByteBuffer view = ByteBuffer.wrap(body).order(java.nio.ByteOrder.LITTLE_ENDIAN);
            check(Short.toUnsignedInt(view.getShort()) == blockLength && Short.toUnsignedInt(view.getShort()) == templateId
                    && Short.toUnsignedInt(view.getShort()) == schemaId && Short.toUnsignedInt(view.getShort()) == version);
        }
    }
    public record Receipt(long offset, long version, Floor achieved, boolean duplicate) {}
    public sealed interface Event permits Boundary, Delivery {}
    public record Boundary(boolean begin, long cut) implements Event {}
    public record Delivery(Row row) implements Event {}

    private final URI endpoint;
    private final Profile profile;
    private final FixedLayout fixed;
    private final String topic;
    private final long generation;
    private final String fingerprint;
    private final String token;

    public NativeSession(URI endpoint, Profile profile, String topic, long generation,
                         String fingerprint, String token) {
        this(endpoint, profile, topic, generation, fingerprint, token, null);
    }

    public static NativeSession fixedSbe(URI endpoint, String topic, long generation, String layoutHash,
                                         FixedLayout layout, String token) {
        return new NativeSession(endpoint, Profile.SBE, topic, generation, layoutHash, token,
                                 java.util.Objects.requireNonNull(layout));
    }

    private NativeSession(URI endpoint, Profile profile, String topic, long generation,
                          String fingerprint, String token, FixedLayout fixed) {
        this.fixed = fixed;
        this.endpoint = endpoint;
        this.profile = profile;
        this.topic = topic;
        this.generation = generation;
        this.fingerprint = fingerprint;
        this.token = token;
    }

    private static void check(boolean ok) throws IOException {
        if (!ok) throw new IOException("Unexpected native response");
    }

    private static JsonObject object(JsonObject v, String key) throws IOException {
        check(v.has(key) && v.get(key).isJsonObject());
        return v.getAsJsonObject(key);
    }

    private static String string(JsonObject v, String key) throws IOException {
        check(v.has(key) && v.get(key).isJsonPrimitive() && v.getAsJsonPrimitive(key).isString());
        return v.get(key).getAsString();
    }

    private static long number(JsonObject v, String key) throws IOException {
        check(v.has(key) && v.get(key).isJsonPrimitive() && v.getAsJsonPrimitive(key).isNumber());
        try { return Long.parseUnsignedLong(v.get(key).getAsString()); }
        catch (NumberFormatException e) { throw new IOException("Invalid unsigned control number", e); }
    }

    private static boolean bool(JsonObject v, String key) throws IOException {
        check(v.has(key) && v.get(key).isJsonPrimitive() && v.getAsJsonPrimitive(key).isBoolean());
        return v.get(key).getAsBoolean();
    }

    private static long decimal(JsonObject v, String key) throws IOException {
        String s = string(v, key);
        check(!s.isEmpty() && s.chars().allMatch(c -> c >= '0' && c <= '9'));
        try { return Long.parseUnsignedLong(s); }
        catch (NumberFormatException e) { throw new IOException("Invalid unsigned position", e); }
    }

    private static long deadline() { return System.nanoTime() + TimeUnit.SECONDS.toNanos(10); }

    /** Demand is exactly one message, with one extra queue slot for terminal errors. */
    private static final class Wire implements WebSocket.Listener, AutoCloseable {
        private final ArrayBlockingQueue<Object> inbox = new ArrayBlockingQueue<>(2);
        private final StringBuilder text = new StringBuilder();
        private final ByteArrayOutputStream binary = new ByteArrayOutputStream();
        private WebSocket socket;
        private volatile int maxFrame = NativeWire.MAX_FRAME;
        private int maxPayload = 262144;
        private long handle;
        private final FixedLayout fixed;

        Wire(FixedLayout fixed) { this.fixed = fixed; }

        void restrict(JsonObject limits) throws IOException {
            long frame = number(limits, "maxFrameBytes");
            long payload = number(limits, "maxPayloadBytes");
            check(frame > 0 && payload > 0);
            maxFrame = (int) Math.min(maxFrame, frame);
            maxPayload = (int) Math.min(maxPayload, payload);
        }

        @Override public void onOpen(WebSocket socket) { socket.request(1); }
        @Override public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
            if (data.length() > maxFrame - text.length()) {
                onError(ws, new IOException("Oversize control"));
                return null;
            }
            text.append(data);
            if (last) {
                inbox.add(text.toString());
                text.setLength(0);
            } else ws.request(1);
            return null;
        }
        @Override public CompletionStage<?> onBinary(WebSocket ws, ByteBuffer data, boolean last) {
            if (data.remaining() > maxFrame - binary.size()) {
                onError(ws, new IOException("Oversize delivery"));
                return null;
            }
            byte[] fragment = new byte[data.remaining()];
            data.get(fragment);
            binary.writeBytes(fragment);
            if (last) {
                inbox.add(binary.toByteArray());
                binary.reset();
            } else ws.request(1);
            return null;
        }
        @Override public CompletionStage<?> onClose(WebSocket ws, int status, String reason) {
            inbox.offer(new IOException("Native socket closed"));
            return null;
        }
        @Override public void onError(WebSocket ws, Throwable error) {
            inbox.offer(new IOException("Native socket failed", error));
            ws.abort();
        }
        @Override public void close() { if (socket != null) socket.abort(); }

        Object receive(long until) throws IOException, InterruptedException, TimeoutException {
            while (true) {
                long remaining = until - System.nanoTime();
                Object input = remaining > 0 ? inbox.poll(remaining, TimeUnit.NANOSECONDS) : null;
                if (input == null) throw new TimeoutException();
                if (input instanceof IOException failure) throw failure;
                socket.request(1);
                if (input instanceof byte[]) return input;
                byte[] utf8 = ((String) input).getBytes(StandardCharsets.UTF_8);
                check(utf8.length <= maxFrame);
                JsonObject v = StrictJson.parseNativeControl(utf8).fields;
                String op = string(v, "op");
                if (op.equals("ERROR")) {
                    check(!string(v, "code").isEmpty());
                    throw new VoltsSession.BrokerException(v);
                }
                if (!op.equals("HEARTBEAT")) return v;
            }
        }

        JsonObject request(JsonObject request, String expected) throws IOException, InterruptedException, TimeoutException {
            String text = request.toString();
            check(text.getBytes(StandardCharsets.UTF_8).length <= maxFrame);
            long until = deadline();
            WebSocketChannel.await(socket.sendText(text, true), until);
            Object result = receive(until);
            check(result instanceof JsonObject);
            JsonObject reply = (JsonObject) result;
            check(string(reply, "op").equals(expected) && string(reply, "rid").equals(string(request, "rid")));
            return reply;
        }
    }

    private static JsonObject command(String op, String rid) {
        JsonObject obj = new JsonObject();
        obj.addProperty("op", op);
        obj.addProperty("rid", rid);
        return obj;
    }

    private Wire bind(String access, Floor floor) throws IOException, InterruptedException, TimeoutException {
        check(fixed == null || floor != Floor.WRITTEN);
        String protocol = fixed == null ? profile.protocol : "volts.sbe.v1";
        Wire w = new Wire(fixed);
        boolean bound = false;
        try {
            w.socket = WebSocketChannel.await(HttpClient.newHttpClient().newWebSocketBuilder()
                    .connectTimeout(Duration.ofSeconds(10)).subprotocols(protocol)
                    .buildAsync(endpoint, w), deadline());
            check(w.socket.getSubprotocol().equals(protocol));
            JsonObject hello = command("HELLO", "hello");
            hello.addProperty("client", "volts-java");
            hello.add("versions", new com.google.gson.JsonArray());
            hello.getAsJsonArray("versions").add(1);
            hello.add("capabilities", new com.google.gson.JsonArray());
            if (fixed == null) hello.getAsJsonArray("capabilities").add("codec_registry");
            else {
                hello.getAsJsonArray("capabilities").add("dx_extensions_v1");
                hello.getAsJsonArray("capabilities").add("sbe_fixed_v1");
            }
            if (floor != Floor.APPLIED) hello.getAsJsonArray("capabilities").add("strict_receipt");
            if (token != null) hello.addProperty("token", token);
            JsonObject welcome = w.request(hello, "WELCOME");
            check(number(welcome, "version") == 1);
            w.restrict(object(welcome, "limits"));
            JsonObject bind = command("BIND", "bind");
            bind.addProperty("topic", topic);
            if (fixed == null) {
                JsonObject nativeProfile = object(welcome, "native");
                check(protocol.equals(string(nativeProfile, "protocol")) && number(nativeProfile, "version") == 1);
                bind.addProperty("access", access);
                bind.addProperty("generation", new java.math.BigInteger(Long.toUnsignedString(generation)));
                bind.addProperty("fingerprint", fingerprint);
            } else {
                JsonObject extensions = object(welcome, "extensions");
                JsonObject spec = object(extensions, "sbe_fixed_v1");
                check(number(spec, "version") == 1 && number(spec, "headerLength") == 8
                        && string(spec, "byteOrder").equals("littleEndian"));
                check(spec.has("operations") && spec.get("operations").isJsonArray());
                var ops = spec.getAsJsonArray("operations");
                boolean write = access.equals("publish");
                check(ops.contains(new com.google.gson.JsonPrimitive("BIND"))
                        && ops.contains(new com.google.gson.JsonPrimitive(write ? "PUBLISH" : "SUBSCRIBE")));
                w.restrict(object(spec, "limits"));
                if (floor == Floor.DURABLE) {
                    JsonObject strict = object(extensions, "strict_receipt");
                    check(number(strict, "version") == 1 && string(strict, "floor").equals("DURABLE"));
                }
                bind.addProperty("access", write ? "write" : "read");
                bind.addProperty("manifestHash", fixed.manifestHash());
                bind.addProperty("layoutHash", fingerprint);
            }
            JsonObject reply = w.request(bind, "BOUND");
            check(topic.equals(string(reply, "topic")) && number(reply, "generation") == generation);
            if (fixed == null) check(fingerprint.equals(string(reply, "fingerprint")));
            else {
                check(fingerprint.equals(string(reply, "layoutHash"))
                        && fixed.manifestHash().equals(string(reply, "manifestHash"))
                        && number(reply, "partition") == 0 && number(reply, "schemaId") == fixed.schemaId()
                        && number(reply, "templateId") == fixed.templateId()
                        && number(reply, "version") == fixed.version() && number(reply, "blockLength") == fixed.blockLength());
                w.restrict(object(reply, "limits"));
            }
            check(floor == Floor.APPLIED || bool(reply, "journaled"));
            w.handle = number(reply, "topicHandle");
            check(w.handle > 0 && w.handle <= 0xffffffffL);
            bound = true;
            return w;
        } finally { if (!bound) w.close(); }
    }

    public Publisher publisher(Floor floor) throws IOException, InterruptedException, TimeoutException {
        return new Publisher(bind("publish", floor), floor);
    }

    public static final class Publisher implements AutoCloseable {
        private final Wire wire;
        private final Floor floor;
        private long rid = 1;
        private boolean pending;
        private Publisher(Wire wire, Floor floor) { this.wire = wire; this.floor = floor; }

        /** Send exactly one row. Empty payload requests a delete. */
        public synchronized Receipt publish(String key, byte[] payload, String id, long seq, Long expected)
                throws IOException, InterruptedException, TimeoutException {
            check(!pending && payload.length <= wire.maxPayload);
            long correlation = rid++;
            if (wire.fixed != null) wire.fixed.validate(payload);
            byte[] bytes = wire.fixed == null
                    ? NativeWire.publish(wire.handle, correlation, key, id, seq, expected, floor, payload)
                    : NativeWire.fixedPublish(wire.handle, correlation, key, id, seq, expected, floor, payload);
            check(bytes.length <= wire.maxFrame);
            long until = deadline();
            pending = true;
            WebSocketChannel.await(wire.socket.sendBinary(ByteBuffer.wrap(bytes), true), until);
            Object result;
            try {
                result = wire.receive(until);
            } catch (VoltsSession.BrokerException error) {
                check(decimal(error.frame, "rid") == correlation);
                pending = bool(error.frame, "retryable") || string(error.frame, "code").contains("UNKNOWN");
                throw error;
            }
            check(result instanceof JsonObject);
            JsonObject reply = (JsonObject) result;
            check(string(reply, "op").equals("ACK") && decimal(reply, "rid") == correlation);
            String level = string(reply, "level");
            if (level.equals("REJECTED") || level.equals("UNCHANGED")) {
                pending = false;
                throw new IOException("Native publication " + level);
            }
            check(level.equals("APPLIED"));
            Floor achieved;
            try { achieved = Floor.valueOf(string(reply, "achieved")); }
            catch (IllegalArgumentException e) { throw new IOException("Unknown receipt floor", e); }
            check(achieved.ordinal() >= floor.ordinal());
            long offset = decimal(reply, "offset");
            long version = decimal(reply, "version");
            check(offset != 0 && version == offset);
            boolean duplicate = reply.has("duplicate") && bool(reply, "duplicate");
            pending = false;
            return new Receipt(offset, version, achieved, duplicate);
        }
        @Override public void close() { wire.close(); }
    }

    /** Snapshot then live when after is null. Otherwise replay strictly after an applied position. */
    public Subscriber subscriber(Long after, JsonObject predicate)
            throws IOException, InterruptedException, TimeoutException {
        Wire w = bind("subscribe", Floor.APPLIED);
        boolean accepted = false;
        try {
            JsonObject req = command("SUBSCRIBE", "sub");
            req.addProperty("sid", "s");
            req.addProperty("topicHandle", w.handle);
            if (after == null) req.addProperty("mode", "snapshot_live");
            else req.addProperty("bookmark", Long.toUnsignedString(after));
            if (predicate != null) req.add("where", predicate);
            JsonObject reply = w.request(req, fixed == null ? "ACCEPTED" : "SUB_BOUND");
            check(string(reply, "sid").equals("s"));
            long sub = number(reply, "subHandle");
            long epoch = number(reply, "epoch");
            check(sub > 0 && sub <= 0xffffffffL && epoch != 0);
            check(fixed == null || (epoch > 0 && epoch <= 0xffffffffL));
            Subscriber subscriber = new Subscriber(w, sub, epoch, after);
            accepted = true;
            return subscriber;
        } finally { if (!accepted) w.close(); }
    }

    public static final class Subscriber implements AutoCloseable {
        private final Wire wire;
        private final long handle;
        private final long epoch;
        private final boolean snapshot;
        private Long cut;
        private long next = 1;
        private long last;
        private boolean live;
        private boolean fenced;
        private Subscriber(Wire wire, long handle, long epoch, Long after) {
            this.wire = wire;
            this.handle = handle;
            this.epoch = epoch;
            this.snapshot = after == null;
            this.last = snapshot ? 0 : after;
        }

        public Event receive() throws IOException, InterruptedException, TimeoutException {
            return receive(Duration.ofSeconds(10));
        }

        /** Bound the entire wait, including heartbeats. Rebind after an interrupted receive. */
        public synchronized Event receive(Duration timeout) throws IOException, InterruptedException, TimeoutException {
            long wait = timeout.toNanos();
            if (wait <= 0) throw new IllegalArgumentException("A positive timeout is required");
            check(!fenced);
            fenced = true;
            Object input = wire.receive(System.nanoTime() + wait);
            if (input instanceof byte[] bytes) {
                Row row = wire.fixed == null ? NativeWire.delivery(bytes) : NativeWire.fixedDelivery(bytes);
                if (wire.fixed != null) wire.fixed.validate(row.payload());
                check(row.topicHandle() == wire.handle && row.subHandle() == handle && row.epoch() == epoch);
                check(row.dseq() == next++ && row.version() == row.offset() && row.payload().length <= wire.maxPayload);
                check(live || (cut != null && Long.compareUnsigned(row.offset(), cut) <= 0));
                if (snapshot && !live) check(row.change() == NativeWire.Change.SNAPSHOT);
                else {
                    check(row.change() != NativeWire.Change.SNAPSHOT && Long.compareUnsigned(row.offset(), last) > 0);
                    last = row.offset();
                }
                fenced = false;
                return new Delivery(row);
            }
            JsonObject v = (JsonObject) input;
            check(!live && string(v, "sid").equals("s") && number(v, "epoch") == epoch);
            boolean begin = cut == null;
            String op = (snapshot ? "SNAPSHOT" : "REPLAY") + (begin ? "_BEGIN" : "_END");
            check(string(v, "op").equals(op));
            long pos = decimal(v, "cut");
            check(Long.compareUnsigned(pos, last) >= 0);
            if (begin) cut = pos;
            else {
                check(pos == cut && decimal(v, "count") == next - 1);
                live = true;
                last = pos;
            }
            fenced = false;
            return new Boundary(begin, pos);
        }
        @Override public void close() { wire.close(); }
    }
}
