import com.google.gson.JsonObject;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import volts.client.VoltsSession;

class Quickstart {
    public static void main(String[] args) throws Exception {
        try (var client = VoltsSession.connectStreams(URI.create(args[0]), Duration.ofSeconds(5), null)) {
            var ack = client.publish("orders", "A", Map.of("qty", 1));
            var patch = new JsonObject();
            patch.addProperty("op", "PATCH");
            patch.addProperty("rid", "patch");
            patch.addProperty("topic", "orders");
            patch.addProperty("key", "A");
            patch.add("baseVersion", ack.get("offset"));
            var increment = new JsonObject();
            increment.addProperty("kind", "INCREMENT");
            increment.addProperty("field", "/filled");
            increment.addProperty("delta", 2);
            var ops = new com.google.gson.JsonArray();
            ops.add(increment);
            patch.add("ops", ops);
            client.sendFrame(patch);
            for (;;) {
                var reply = client.receiveFrame();
                if (patch.get("rid").equals(reply.get("rid"))) {
                    System.out.println(reply);
                    break;
                }
            }
        }
    }
}
