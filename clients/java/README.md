# Volts for Java

## Five-minute quickstart

From the repository root, use a disposable local broker at the URL below. With the broker binary built, start it in another terminal with `target/debug/volts-broker`.

```sh
bash clients/java/build.sh
java -cp 'target/java/*' clients/java/Quickstart.java ws://127.0.0.1:9000/v1/ws
```

Use JDK 17 or later. The example prints the PATCH outcome. Inspect BrokerException.frame on refusal and keep draining outstanding batch members with receiveFrame(). After a disconnect, open a fresh session and subscribe from the last processed bookmark. Never resend an uncertain write automatically. See the [live matrix](../../docs/SDK_CONFORMANCE.md).


Use `VoltsSession` for one blocking caller or `VoltsPipelinedSession` for concurrent publishing and subscription routing with the JDK WebSocket client and Gson. Run the [order example](../../examples/java/FirstOrder.java) from the repository root with JDK 17+, curl, `sha256sum` or `shasum`, and the [local broker build tools](../../examples/README.md).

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

Put `target/java/volts.jar` and `target/java/gson-2.13.2.jar` on your classpath. Save this example as `Publish.java`. Use one caller per blocking session and close with try-with-resources.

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

## Concurrent publishing and snapshots

`VoltsPipelinedSession` has one writer and one reader per connection. Use the asynchronous methods to submit calls from multiple threads. In this example `uri` is the WebSocket URI and `timeout` is a positive `Duration`. The final waits belong on a caller thread. The returned stages can also be composed without blocking.

```java
var opening = volts.client.VoltsPipelinedSession.connectAsync(uri, timeout);
try (var session = opening.toCompletableFuture().get()) {
    var accepted = session.subscribeAsync("desk", "orders", null).toCompletableFuture().get();
    int epoch = accepted.get("epoch").getAsInt();
    var count = new java.util.concurrent.atomic.AtomicLong();
    var end = session.readSnapshotAsync("desk", epoch, timeout, rows -> {
        count.addAndGet(rows.size());
    }).toCompletableFuture().get();
    System.out.println("Rows " + count.get() + " at " + end.get("cut"));

    var update = session.receiveAsync("desk", timeout);
    var reply = session.publishAsync("orders", "K", java.util.Map.of("filled", "5"));
    System.out.println(reply.toCompletableFuture().get());
    System.out.println(update.toCompletableFuture().get());
    session.unsubscribeAsync("desk", epoch).toCompletableFuture().get();
}
```

Use a unique subscription ID per active stream. Run one read per ID at a time. The snapshot consumer receives one `ROWS` page at a time off the socket reader. Return promptly. It shares a single monotonic deadline across the snapshot and checks the epoch, delivery sequence, matching cut and final row count before returning `SNAPSHOT_END`. Keep rows provisional until completion. A callback already running cannot be interrupted by the deadline. Discard partial state on failure. After the snapshot, use `receiveAsync(sid, wait)` to read live frames. Check the operation, epoch, delivery sequence and key before acting. A subscription can see other writers' updates. Avoid a competing unfiltered `receive()` loop.

The pipeline bounds outstanding commands at 256 and their combined serialized size at 4,194,304 UTF-16 code units. Async admission fails when full. Blocking submissions wait for credit within the command deadline. The split `submit` and `awaitReply` API also limits uncollected results to 256. Always collect a submitted ID once. Unclaimed deliveries have a separate limit of 1,024 frames and 4,194,304 UTF-16 code units. An overloaded inbox closes the session.

A correlated `ERROR` fails its own command with `VoltsSession.BrokerException`. A command deadline or transport failure can leave the write outcome unknown. Reconcile before resending. A read deadline ends that wait only. Cancelling a derived future does not retract a submitted command or a reserved receive. There is no automatic replay or leader failover. See `tests/AsyncLiveTest.java` for two streams, 128 outstanding publishes and exact offset comparisons against a live broker.

## Consume an accepted stream with demand

After snapshot completion, call `session.deliveries(sid, Duration.ofSeconds(10)).subscribe(subscriber)`. In onSubscribe save the handle and call request(1). Request the next frame after applying the current one. Each request counts an entire frame, including a boundary. END completes the publisher. A second reader on the same sid receives an error. The session buffers up to 1,024 frames or 4,194,304 UTF-16 code units. Overflow closes the connection. A timeout starts when the consumer asks for a frame.

Cancel the local subscription before switching readers. Use unsubscribeAsync with the accepted epoch to stop delivery at the broker. Call reconnectAsync with the selected URI, deadline and current credentials to replace the socket. Subscribe and verify a new snapshot before displaying live state. Check the original outcome of outstanding writes after a disconnect.

Use `Topic.fixedDecimal(new BigDecimal("9007199254740993.00"), 18, 2)` for schema decimal strings. Scale and precision are checked before conversion to plain text.

## Blocking session failures

Drain the inbox regularly. It holds up to 1,024 interleaved messages or 4,194,304 UTF-16 code units. Overflow, a broker `ERROR`, transport failure or network timeout closes the session. Inspect `VoltsSession.BrokerException.frame` for a refusal.

The SDK never retries writes automatically. Reconcile a timed-out write before resending it. After a disconnect or a gap in `dseq`, open a new session and take a fresh snapshot.

## Tests and coverage

`./clients/java/test.sh` uses an ephemeral loopback listener to verify the WebSocket upgrade, HELLO and fragmented messages. Scripted frames exercise subscription ordering, inbox limits, deadlines and malformed replies. The standalone `src/VoltsWireConformance.java` checks the golden binary fixture and rejects corrupt variants. Default sessions use [JSON WebSockets](../../docs/protocol.md).

For coverage of the client JAR, run `./clients/java/test.sh --coverage` with JDK 17 or 21. The script downloads and verifies JaCoCo 0.8.13 on first use. Open `target/coverage/java/html/index.html` or read `target/coverage/java/coverage.xml`. The separate fixture checker is outside the JAR.

## Experimental SBE and Protobuf

Choose `NativeSession.Profile.SBE` or `NativeSession.Profile.PROTOBUF` and supply the approved fingerprint and generation. The [blocking native client](src/volts/client/NativeSession.java) requires an exact subprotocol, WELCOME and binding match. Use one handle per connection. The final argument is an optional bearer token.

```java
import volts.client.NativeSession;
import volts.wire.NativeWire;

// Supply the matching URI, schema fingerprint and encoded quote in a method.
var settings = new NativeSession(uri, NativeSession.Profile.SBE, "quotes", 1, fingerprint, null);
try (var pub = settings.publisher(NativeWire.Floor.DURABLE)) {
    var receipt = pub.publish("ACME", quoteBytes, "desk-7", 1, null);
    System.out.println(Long.toUnsignedString(receipt.offset()));
}
```

Use the journaled quote manifest for a durable write. Pass a `wss://` URI for TLS with the JDK's configured trust store. The `native` peer in the [test harness](../../scripts/test-native-clients.py) uses a private temporary test certificate. Use the application CA in deployment.

The final argument of `publish` is an optional expected version. Send an empty byte array to delete by key. A failed or interrupted call can leave a committed write. Reopen the publisher and reconcile with the original bytes, expected version and producer tuple. Inspect `VoltsSession.BrokerException.frame` for a broker error. A conflicting retry reports `SEQUENCE_CONFLICT`. A malformed or missing receipt, a retryable error or an unknown outcome prevents further writes on that handle.

Use `settings.subscriber(null, predicate)` for a snapshot followed by live changes or pass the last applied offset as the first argument for replay. Use `subscriber.receive()` for a ten-second wait or `subscriber.receive(Duration.ofSeconds(30))` for a longer one. Heartbeats do not extend the deadline. Reconnect and rebind after a timeout or an interrupted stream. Inspect boundary events before installing a snapshot. Every row owns its body. Decode it with the matching application schema. Use `Long.toUnsignedString` when displaying unsigned 64-bit values.

[NativePeer.java](native/NativePeer.java) uses independently generated SBE and Protobuf classes. The [generator and live test recipe](../../spec/sbe/v1/README.md) produces `target/sbe/volts-quote.jar` with those classes and sample schemas using a separate JDK 21 build. The normal Java SDK and its [scripted session tests](tests/NativeSessionTest.java) target release 17.

### Fixed SBE handoff profile

Select `volts.sbe.v1` with `NativeSession.fixedSbe(uri, topic, generation, layoutHash, layout, token)`. Build `NativeSession.FixedLayout` with the manifest hash, schema ID, template ID, version and block length from your approved descriptor. Each delivered row also exposes `previousVersion()` and `ingestNs()`. The [AAPL bid/ask example](../../spec/sbe/v1/fixed.md) uses the applied floor. The same profile supports DURABLE on journaled topics.
