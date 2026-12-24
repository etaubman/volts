# Volts for Java

Use one blocking session to publish and consume JSON with the JDK WebSocket client and Gson. Run the [order example](../../examples/java/FirstOrder.java) from the repository root with JDK 17+, curl, `sha256sum` or `shasum`, and the [local broker build tools](../../examples/README.md).

```sh
./examples/run java
```

Look for `Snapshot` and `Live` with the same key. The example reads a working order, then checks that a fill of `25` arrives at the acknowledged offset. [Explore the Java examples](../../examples/README.md#java) to update a quote, select rows, observe a filter exit or stop one of two subscriptions.

The launcher uses a temporary broker. To write to `orders` on an existing development broker, run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/java/run.sh`.

## Build and use

The Bash build uses `curl` to download Gson 2.13.2 from Maven Central on the first run. It checks the JAR's SHA-256 with `sha256sum` or `shasum` on each build. For offline builds, prepopulate `target/java/gson-2.13.2.jar`.

```sh
./clients/java/build.sh
./clients/java/test.sh
```

Put `target/java/volts.jar` and `target/java/gson-2.13.2.jar` on your classpath. Save this example as `Publish.java`. Use one caller per session and close with try-with-resources.

```java
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import volts.client.VoltsSession;

class Publish {
    public static void main(String[] args) throws Exception {
        var uri = URI.create("ws://127.0.0.1:9000/v1/ws");
        try (var session = VoltsSession.connect(uri, Duration.ofSeconds(10))) {
            var key = "JAVA-" + UUID.randomUUID();
            var ack = session.publish("orders", key,
                    Map.of("region", "EMEA", "status", "WORKING", "filled", "0"));
            System.out.println(key + " " + ack.get("offset") + " " + ack.get("achieved"));
        }
    }
}
```

With a development broker listening on port 9000, use Java's source launcher from the repository root.

```sh
java -cp 'target/java/*' Publish.java
```

The output shows the new key, its commit offset and the [achieved receipt level](../../docs/RECEIPT_LEVELS.md).

## Session behaviour

Supply a third argument to `connect` for `HELLO` authentication. Use `wss://` for credentials. Inspect `welcome()` for the session ID and limits.

1. Call `subscribe(sid, topic, where)` with a unique subscription ID. Pass `null` for an unfiltered subscription. Save `accepted.get("epoch").getAsInt()` from the returned `ACCEPTED` frame.
2. Route each `JsonObject` from `receive()` by `sid`. Collect all `ROWS` batches through `SNAPSHOT_END`, then apply `UPSERT` and `REMOVE` by key. Pass the remaining `Duration` to `receive(remaining)` to bound the whole loop.
3. Call `publish(topic, key, data)` with the complete document. The SDK serializes it with Gson and waits for the matching `ACK`. If a delivery arrives first, `receive()` returns it from the queue.
4. Stop the subscription with `unsubscribe(sid, epoch)`. Other subscriptions on the same session stay active.

## Handle failures

Drain the inbox regularly. It holds up to 1,024 interleaved messages or 4,194,304 UTF-16 code units. Overflow, a broker `ERROR`, transport failure or network timeout closes the session. Inspect `VoltsSession.BrokerException.frame` for a refusal.

The SDK never retries writes automatically. Reconcile a timed-out write before resending it. After a disconnect or a gap in `dseq`, open a new session and take a fresh snapshot.

## Tests and coverage

`./clients/java/test.sh` uses an ephemeral loopback listener to verify the WebSocket upgrade, HELLO and fragmented messages. Scripted frames exercise subscription ordering, inbox limits, deadlines and malformed replies. The standalone `src/VoltsWireConformance.java` checks the golden binary fixture and rejects corrupt variants. Live sessions use [JSON WebSockets](../../docs/protocol.md).

For coverage of the client JAR, run `./clients/java/test.sh --coverage` with JDK 17 or 21. The script downloads and verifies JaCoCo 0.8.13 on first use. Open `target/coverage/java/html/index.html` or read `target/coverage/java/coverage.xml`. The separate fixture checker is outside the JAR.
