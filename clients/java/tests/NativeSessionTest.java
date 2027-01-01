package volts.client;

import static volts.client.SessionTest.fails;
import static volts.client.WebSocketTest.exchange;
import static volts.client.WebSocketTest.readControl;
import static volts.client.WebSocketTest.readFrame;
import static volts.client.WebSocketTest.send;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import volts.wire.NativeWire;
import volts.wire.NativeWire.Floor;

/** Verify the SDK on a scripted loopback connection, including downgrade and receipt failures. */
final class NativeSessionTest {
    private static final String PROTOCOL = "flux.sbe.v1";
    private static final String WELCOME = """
            {"op":"WELCOME","rid":"hello","native":{"protocol":"flux.sbe.v1","version":1},
             "limits":{"maxFrameBytes":1048576,"maxPayloadBytes":262144}}
            """;
    private static final String BOUND = """
            {"op":"BOUND","rid":"bind","topic":"quotes","fingerprint":"hash","generation":1,
             "topicHandle":7,"journaled":true}
            """;
    private static final String ACK = """
            {"op":"ACK","rid":"1","level":"APPLIED","achieved":"DURABLE","duplicate":true,
             "offset":"18446744073709551615","version":"18446744073709551615"}
            """;

    private static NativeSession settings(URI url) {
        return new NativeSession(url, NativeSession.Profile.SBE, "quotes", 1, "hash", "desk");
    }

    private static void bind(Socket socket, DataOutputStream out, String access, String bound) throws Exception {
        var hello = readControl(socket);
        assert hello.get("token").getAsString().equals("desk");
        assert hello.get("capabilities").toString().contains("strict_receipt") == access.equals("publish");
        send(out, 0x81, WELCOME);
        var request = readControl(socket);
        assert request.get("op").getAsString().equals("BIND");
        assert request.get("access").getAsString().equals(access);
        send(out, 0x81, bound);
    }

    static void run() throws Exception {
        exchange(PROTOCOL, false, null,
                url -> fails(IOException.class, () -> settings(url).publisher(Floor.DURABLE)));
        exchange(PROTOCOL, true, (socket, out) -> {
            readControl(socket);
            send(out, 0x81, WELCOME.replace("flux.sbe.v1", "flux.protobuf.v1"));
        }, url -> fails(IOException.class, () -> settings(url).publisher(Floor.DURABLE)));
        for (String bad : new String[]{BOUND.replace("hash", "other"), BOUND.replace("true", "false")}) {
            exchange(PROTOCOL, true, (socket, out) -> bind(socket, out, "publish", bad),
                    url -> fails(IOException.class, () -> settings(url).publisher(Floor.DURABLE)));
        }

        byte[] body = Files.readAllBytes(Path.of("spec/sbe/v1/quote.sbe"));
        for (String ack : new String[]{ACK, ACK.replace("DURABLE", "WRITTEN"),
                ACK.replace("\"1\"", "\"2\""), ACK.replace("true", "\"true\"")}) {
            exchange(PROTOCOL, true, (socket, out) -> {
                bind(socket, out, "publish", BOUND);
                byte[] expected = NativeWire.publish(7, 1, "ACME", "p1", 1, null, Floor.DURABLE, body);
                assert Arrays.equals(expected, readFrame(socket, 0x82));
                send(out, 0x81, ack);
            }, url -> {
                try (var pub = settings(url).publisher(Floor.DURABLE)) {
                    if (ack.equals(ACK)) {
                        var receipt = pub.publish("ACME", body, "p1", 1, null);
                        assert receipt.offset() == -1 && receipt.version() == -1 && receipt.duplicate();
                    } else {
                        fails(IOException.class, () -> pub.publish("ACME", body, "p1", 1, null));
                        fails(IOException.class, () -> pub.publish("ACME", body, "p1", 2, null));
                    }
                }
            });
        }
        exchange(PROTOCOL, true, (socket, out) -> {
            bind(socket, out, "subscribe", BOUND);
            assert readControl(socket).get("bookmark").getAsString().equals("0");
            send(out, 0x81, """
                    {"op":"ACCEPTED","rid":"sub","sid":"s","subHandle":19,"epoch":3}
                    """);
            send(out, 0x81, """
                    {"op":"REPLAY_BEGIN","sid":"s","epoch":3,"cut":"9007199254740993"}
                    """);
            byte[] row = Files.readAllBytes(Path.of("spec/sbe/v1/vectors/delivery.bin"));
            send(out, 0x02, Arrays.copyOf(row, 42));
            send(out, 0x80, Arrays.copyOfRange(row, 42, row.length));
            send(out, 0x82, row); // repeated delivery sequence
        }, url -> {
            try (var sub = settings(url).subscriber(0L, null)) {
                assert sub.receive().equals(new NativeSession.Boundary(true, 9007199254740993L));
                var event = (NativeSession.Delivery) sub.receive();
                assert Arrays.equals(event.row().payload(), body);
                fails(IOException.class, sub::receive);
                fails(IOException.class, sub::receive);
            }
        });
        System.out.println("java_native_session_tests_ok");
    }
}
