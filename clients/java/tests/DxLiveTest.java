import com.google.gson.JsonObject;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import volts.client.VoltsSession;
import volts.client.VoltsPipelinedSession;

public final class DxLiveTest {
    record Order(int qty) {}
    public static void main(String[] args) throws Exception {
        var address = URI.create(args[0]);
        var timeout = Duration.ofSeconds(5);
        try (var initial = VoltsPipelinedSession.connectAsync(address, timeout).toCompletableFuture().get();
             var fresh = initial.reconnectAsync(address, timeout, null).toCompletableFuture().get()) {
            if (fresh.welcome().get("version").getAsInt() != 1) throw new AssertionError("renegotiation");
        }
        try (var session = VoltsSession.connectDx(URI.create(args[0]), Duration.ofSeconds(5), null)) {
            var orders = session.topic("orders", Order.class);
            if (orders.get("A").value().orElseThrow().data().qty() != 100) throw new AssertionError("image");
            var batch = orders.getMany(List.of("A", "absent", "A")).value();
            if (!batch.get(0).equals(batch.get(2)) || batch.get(1).isPresent()) throw new AssertionError("ordering");
            if (!orders.count(null, null).value().equals("3")) throw new AssertionError("count");
            var page = orders.query(new JsonObject(), null, 2);
            if (page.rows().size() != 2 || orders.next(page).rows().size() != 1) throw new AssertionError("paging");
            if (!orders.describe().get("topic").getAsString().equals("orders")) throw new AssertionError("describe");
        }
    }
}
