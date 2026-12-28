package volts.wire;

import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

/** Strict RFC 8259-style JSON object parsing for wire payloads (duplicate keys, no trailing tokens). */
public final class StrictJson {
    private StrictJson() {}

    public static final class TopObject {
        public final com.google.gson.JsonObject fields = new com.google.gson.JsonObject();
    }

    public static TopObject parseTopObject(byte[] utf8) throws IOException {
        String text = new String(utf8, StandardCharsets.UTF_8);
        try (JsonReader r = new JsonReader(new StringReader(text))) {
            r.setStrictness(com.google.gson.Strictness.STRICT);
            TopObject out = new TopObject();
            expectToken(r, JsonToken.BEGIN_OBJECT);
            r.beginObject();
            Set<String> keys = new HashSet<>();
            while (r.peek() != JsonToken.END_OBJECT) {
                String name = r.nextName();
                if (!keys.add(name)) {
                    throw new IOException("duplicate key");
                }
                out.fields.add(name, readValue(r));
            }
            r.endObject();
            if (r.peek() != JsonToken.END_DOCUMENT) {
                throw new IOException("trailing token");
            }
            return out;
        }
    }

    private static com.google.gson.JsonElement readValue(JsonReader r) throws IOException {
        return switch (r.peek()) {
            case BEGIN_ARRAY -> {
                com.google.gson.JsonArray arr = new com.google.gson.JsonArray();
                r.beginArray();
                while (r.peek() != JsonToken.END_ARRAY) {
                    arr.add(readValue(r));
                }
                r.endArray();
                yield arr;
            }
            case BEGIN_OBJECT -> {
                com.google.gson.JsonObject obj = new com.google.gson.JsonObject();
                r.beginObject();
                Set<String> keys = new HashSet<>();
                while (r.peek() != JsonToken.END_OBJECT) {
                    String n = r.nextName();
                    if (!keys.add(n)) {
                        throw new IOException("duplicate nested key");
                    }
                    obj.add(n, readValue(r));
                }
                r.endObject();
                yield obj;
            }
            case STRING -> new com.google.gson.JsonPrimitive(r.nextString());
            case NUMBER -> {
                String num = r.nextString();
                try {
                    yield new com.google.gson.JsonPrimitive(Long.parseLong(num));
                } catch (NumberFormatException ex) {
                    yield new com.google.gson.JsonPrimitive(num);
                }
            }
            case BOOLEAN -> new com.google.gson.JsonPrimitive(r.nextBoolean());
            case NULL -> {
                r.nextNull();
                yield com.google.gson.JsonNull.INSTANCE;
            }
            default -> throw new IOException("bad token");
        };
    }

    private static void expectToken(JsonReader r, JsonToken tok) throws IOException {
        if (r.peek() != tok) {
            throw new IOException("unexpected token");
        }
    }
}