package volts.client;

import com.google.gson.JsonObject;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/** Typed application reads backed by one negotiated session. */
public final class Topic<T> {
    public record Position(String topic, String generation, String offset) {}
    public record Row<T>(String key, String version, T data) {}
    public record Read<T>(Position cut, T value) {}
    public record Page<T>(Position cut, String queryId, List<Row<T>> rows, Optional<String> cursor) {}

    private final VoltsSession session;
    private final String name;
    private final Function<JsonObject,T> decode;

    Topic(VoltsSession session, String name, Function<JsonObject,T> decode) {
        this.session = session;
        this.name = name;
        this.decode = decode;
    }

    /** Preserve declared precision and scale on decimal-string fields. */
    public static String fixedDecimal(BigDecimal value, int precision, int scale) {
        if (precision < 1 || precision > 38 || scale < 0 || scale > precision ||
                value.scale() != scale || value.precision() > precision) {
            throw new IllegalArgumentException("Decimal outside schema bounds");
        }
        return value.toPlainString();
    }

    private JsonObject request() {
        var body = new JsonObject();
        body.addProperty("topic", name);
        return body;
    }

    private static String decimal(JsonObject frame, String field) throws IOException {
        if (!frame.has(field) || !frame.get(field).isJsonPrimitive()
                || !frame.getAsJsonPrimitive(field).isString()) throw new IOException("Expected uint64");
        var value = frame.get(field).getAsString();
        try {
            if (Long.toUnsignedString(Long.parseUnsignedLong(value)).equals(value)) return value;
        } catch (NumberFormatException e) {
            throw new IOException("Invalid uint64", e);
        }
        throw new IOException("Non-canonical uint64");
    }

    private Position cut(JsonObject reply) throws IOException {
        var at = reply.getAsJsonObject("cut");
        if (!name.equals(at.get("topic").getAsString()) || !"0".equals(at.get("partition").getAsString())) {
            throw new IOException("Wrong query position");
        }
        return new Position(name, at.get("generation").getAsString(), decimal(at, "offset"));
    }

    private Row<T> row(JsonObject image, Position position) throws IOException {
        var version = decimal(image, "version");
        if (Long.compareUnsigned(Long.parseUnsignedLong(version), Long.parseUnsignedLong(position.offset())) > 0) {
            throw new IOException("Row beyond cut");
        }
        return new Row<>(image.get("key").getAsString(), version, decode.apply(image.getAsJsonObject("data")));
    }

    private Optional<Row<T>> item(JsonObject reply, String key, Position pos) throws IOException {
        if (!key.equals(reply.get("key").getAsString()) || !reply.getAsJsonPrimitive("found").isBoolean()
                || reply.get("found").getAsBoolean() != reply.has("row")) throw new IOException("Invalid lookup");
        if (!reply.has("row")) return Optional.empty();
        var result = row(reply.getAsJsonObject("row"), pos);
        if (!key.equals(result.key())) throw new IOException("Wrong row key");
        return Optional.of(result);
    }

    public Read<Optional<Row<T>>> get(String key) throws IOException, InterruptedException, TimeoutException {
        var body = request();
        body.addProperty("key", key);
        var reply = session.readCommand("dx_read_v1", "GET", "GET_RESULT", body);
        var at = cut(reply);
        return new Read<>(at, item(reply, key, at));
    }

    public Read<List<Optional<Row<T>>>> getMany(List<String> keys)
            throws IOException, InterruptedException, TimeoutException {
        var ordered = List.copyOf(keys);
        if (ordered.isEmpty() || ordered.size() > 256) throw new IllegalArgumentException("Expected 1 to 256 keys");
        var body = request();
        var list = new com.google.gson.JsonArray();
        ordered.forEach(list::add);
        body.add("keys", list);
        var reply = session.readCommand("dx_read_v1", "GET_MANY", "GET_MANY_RESULT", body);
        var at = cut(reply);
        var items = reply.getAsJsonArray("items");
        if (items.size() != ordered.size()) throw new IOException("Incomplete batch");
        var rows = new ArrayList<Optional<Row<T>>>();
        for (int i = 0; i < items.size(); i++) {
            rows.add(item(items.get(i).getAsJsonObject(), ordered.get(i), at));
        }
        return new Read<>(at, List.copyOf(rows));
    }

    public Read<String> count(JsonObject filter, JsonObject params)
            throws IOException, InterruptedException, TimeoutException {
        var body = request();
        if (filter != null) body.add("filter", filter);
        if (params != null) body.add("params", params);
        var reply = session.readCommand("dx_read_v1", "COUNT", "COUNT_RESULT", body);
        if (!reply.get("exact").getAsBoolean()) throw new IOException("Expected exact count");
        return new Read<>(cut(reply), decimal(reply, "count"));
    }

    public JsonObject describe() throws IOException, InterruptedException, TimeoutException {
        return session.readCommand("dx_read_v1", "DESCRIBE_TOPIC", "TOPIC_DESCRIPTION", request());
    }

    private Page<T> page(String op, JsonObject body) throws IOException, InterruptedException, TimeoutException {
        var reply = session.readCommand("dx_query_v1", op, "QUERY_PAGE", body);
        var at = cut(reply);
        if (!reply.getAsJsonPrimitive("done").isBoolean() || reply.get("done").getAsBoolean() == reply.has("cursor")) {
            throw new IOException("Inconsistent query cursor");
        }
        var images = reply.getAsJsonArray("rows");
        if (images.size() > 256) throw new IOException("Oversized page");
        var rows = new ArrayList<Row<T>>();
        for (var image : images) rows.add(row(image.getAsJsonObject(), at));
        var cursor = reply.has("cursor") ? Optional.of(reply.get("cursor").getAsString()) : Optional.<String>empty();
        return new Page<>(at, reply.get("queryId").getAsString(), List.copyOf(rows), cursor);
    }

    public Page<T> query(JsonObject plan, JsonObject params, int pageSize)
            throws IOException, InterruptedException, TimeoutException {
        var body = request();
        body.add("plan", plan);
        if (params != null) body.add("params", params);
        body.addProperty("pageSize", pageSize);
        return page("QUERY", body);
    }

    public Page<T> next(Page<T> previous) throws IOException, InterruptedException, TimeoutException {
        var body = new JsonObject();
        body.addProperty("cursor", previous.cursor().orElseThrow());
        var page = page("QUERY_NEXT", body);
        if (!previous.cut().equals(page.cut()) || !previous.queryId().equals(page.queryId())) {
            throw new IOException("Query cut changed");
        }
        return page;
    }

    public void cancel(Page<T> page) throws IOException, InterruptedException, TimeoutException {
        var body = new JsonObject();
        body.addProperty("queryId", page.queryId());
        session.readCommand("dx_query_v1", "QUERY_CANCEL", "ACK", body);
    }
}
