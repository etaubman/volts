# Volts for Java

Run the [order example](../../examples/java/FirstOrder.java) with a temporary broker from the repository root.

```sh
./examples/run java
```

The example publishes a working order, reads its filtered snapshot, publishes a fill and compares the delivered version to the publisher's ACK. To use an existing development broker, run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/java/run.sh`. This writes to the `orders` topic.

## Build and use

Use a JDK 17 or newer. The Bash build uses `curl` to download Gson 2.13.2 from Maven Central on the first run. It checks the JAR's SHA-256 with `sha256sum` or `shasum` on each build. For offline builds, prepopulate `target/java/gson-2.13.2.jar`.

```sh
./clients/java/build.sh
./clients/java/test.sh
```

Put `target/java/volts.jar` and `target/java/gson-2.13.2.jar` on your classpath. The SDK uses the JDK WebSocket client. Use one caller per session and close with try-with-resources.

```java
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import volts.client.VoltsSession;

class Publish {
    public static void main(String[] args) throws Exception {
        var uri = URI.create("ws://127.0.0.1:9000/v1/ws");
        try (var session = VoltsSession.connect(uri, Duration.ofSeconds(10))) {
            var ack = session.publish("orders", "order-42",
                    Map.of("region", "EMEA", "status", "WORKING", "filled", "0"));
            System.out.println(ack.get("offset"));
        }
    }
}
```

## Session behaviour

- Supply an optional third argument to `connect` for a HELLO token. Use `wss://` for credentials. Inspect `welcome()` for the session ID and limits.
- `subscribe(sid, topic, where)` returns the matching ACCEPTED frame. Choose a unique subscription ID. Pass `null` for an unfiltered subscription. Keep the epoch for `unsubscribe(sid, epoch)`.
- `receive()` returns one Gson `JsonObject`. Route frames by `sid`, collect all ROWS batches through SNAPSHOT_END and then handle UPSERT and REMOVE. Use `receive(remaining)` to bound a loop by a shared deadline.
- `publish(topic, key, data)` serialises the document with Gson and waits for the matching ACK. The session retains interleaved frames in arrival order up to 1,024 messages or 4,194,304 UTF-16 code units. Drain them with `receive()`.
- On broker ERROR inspect `VoltsSession.BrokerException.frame`. A broker error, inbox overflow, transport failure or network timeout closes the session. A timed-out write may already have succeeded. The SDK does not retry. Open a fresh session and take a new snapshot on disconnect or a gap in `dseq`.

## Tests and coverage

`./clients/java/test.sh` uses an ephemeral loopback listener to verify the WebSocket upgrade, HELLO and fragmented messages. Scripted frames exercise subscription ordering, inbox limits, deadlines and malformed replies. The standalone `src/VoltsWireConformance.java` checks the golden binary fixture and rejects corrupt variants. Live sessions use [JSON WebSockets](../../docs/protocol.md).

For coverage of the client JAR, run `./clients/java/test.sh --coverage` with JDK 17 or 21. The script downloads and verifies JaCoCo 0.8.13 on first use. Open `target/coverage/java/html/index.html` or read `target/coverage/java/coverage.xml`. The separate fixture checker is outside the JAR.
