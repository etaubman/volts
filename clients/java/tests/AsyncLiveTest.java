package volts.client;

import com.google.gson.JsonObject;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

/** Run against an isolated broker with -ea and its loopback WebSocket URL. */
public final class AsyncLiveTest {
    private static final Duration WAIT = Duration.ofSeconds(5);

    private static JsonObject read(VoltsPipelinedSession client, String sid, long deadline)
            throws Exception {
        long remaining = deadline - System.nanoTime();
        var msg = client.receiveAsync(sid, Duration.ofNanos(remaining))
                .toCompletableFuture().get(remaining, TimeUnit.NANOSECONDS);
        assert msg.get("sid").getAsString().equals(sid);
        return msg;
    }

    public static void main(String[] args) throws Exception {
        if (!AsyncLiveTest.class.desiredAssertionStatus()) throw new IllegalStateException("Use -ea");
        String key = "JAVA-async-" + UUID.randomUUID();
        try (var client = VoltsPipelinedSession.connectAsync(URI.create(args[0]), WAIT, null,
                args.length > 1 ? Integer.parseInt(args[1]) : 1, 65536)
                .toCompletableFuture().get(10, TimeUnit.SECONDS)) {
            var seed = client.publishAsync("orders", key, Map.of("filled", "0", "region", "EMEA"))
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
            String filter = "/key = '" + key + "'";
            var a = client.subscribeAsync("first", "orders", filter);
            var b = client.subscribeAsync("second", "orders", filter);
            var first = a.toCompletableFuture().get(5, TimeUnit.SECONDS);
            var second = b.toCompletableFuture().get(5, TimeUnit.SECONDS);
            var snapshots = new ArrayList<CompletionStage<JsonObject>>();
            for (var accepted : new JsonObject[]{second, first}) {
                snapshots.add(client.readSnapshotAsync(accepted.get("sid").getAsString(),
                        accepted.get("epoch").getAsInt(), WAIT, rows -> {
                            for (var item : rows) {
                                var row = item.getAsJsonObject();
                                assert seed.get("offset").equals(row.get("version"));
                                assert row.get("key").getAsString().equals(key);
                            }
                        }));
            }
            for (var snapshot : snapshots) {
                var end = snapshot.toCompletableFuture().get(5, TimeUnit.SECONDS);
                assert end.get("count").getAsInt() == 1;
                assert seed.get("offset").equals(end.getAsJsonObject("cut").get("0"));
            }
            var writes = new ArrayList<CompletionStage<JsonObject>>();
            for (int i = 1; i <= 128; i++) {
                writes.add(client.publishAsync("orders", key, Map.of("filled", Integer.toString(i))));
            }
            long deadline = System.nanoTime() + WAIT.toNanos();
            for (int i = 0; i < writes.size(); i++) {
                var ack = writes.get(i).toCompletableFuture().get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                assert ack.get("op").getAsString().equals("ACK");
                for (String sid : new String[]{"first", "second"}) {
                    var update = read(client, sid, deadline);
                    assert update.get("op").getAsString().equals("UPSERT") : update;
                    assert update.get("key").getAsString().equals(key);
                    assert update.get("version").equals(ack.get("offset"));
                    assert update.getAsJsonObject("data").get("filled").getAsInt() == i + 1;
                }
            }
            for (var accepted : new JsonObject[]{first, second}) {
                var ack = client.unsubscribeAsync(accepted.get("sid").getAsString(),
                        accepted.get("epoch").getAsInt()).toCompletableFuture().get(5, TimeUnit.SECONDS);
                assert ack.get("op").getAsString().equals("ACK");
            }
            System.out.println("java_async_live_ok snapshots=2 publishes=128 ordered_updates=256 unsubscribed=2");
        }
    }
}
