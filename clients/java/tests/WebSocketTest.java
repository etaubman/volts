package volts.client;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;
import static volts.client.SessionTest.fails;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.BufferedReader;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** A single RFC 6455 upgrade and a scripted reply over an ephemeral loopback socket. */
final class WebSocketTest {
    private static final Duration WAIT = Duration.ofSeconds(5);

    interface Client { void run(URI url) throws Exception; }
    interface Script { void run(Socket socket, DataOutputStream out) throws Exception; }
    private interface Peer { void reply(DataOutputStream out) throws Exception; }

    private static ServerSocket bind() throws IOException {
        return new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
    }

    private static URI url(ServerSocket server) {
        return URI.create("ws://127.0.0.1:" + server.getLocalPort() + "/v1/ws");
    }

    private static void exchange(boolean negotiate, String token, Peer peer, Client client) throws Exception {
        exchange("flux.json.v1", negotiate, (socket, out) -> {
            var hello = readControl(socket);
            assert hello.get("op").getAsString().equals("HELLO");
            assert hello.get("rid").getAsString().equals("1");
            assert hello.get("versions").toString().equals("[1]");
            assert hello.get("client").getAsString().equals("volts-java");
            if (token == null) assert !hello.has("token");
            else assert hello.get("token").getAsString().equals(token);
            peer.reply(out);
        }, client);
    }

    static void exchange(String protocol, boolean negotiate, Script script, Client client) throws Exception {
        try (var server = bind()) {
            server.setSoTimeout(5000);
            var done = new CountDownLatch(1);
            var serve = new FutureTask<Void>(() -> {
                try (var socket = server.accept()) {
                    socket.setSoTimeout(5000);
                    var out = new DataOutputStream(socket.getOutputStream());
                    upgrade(socket, out, protocol, negotiate);
                    if (negotiate) script.run(socket, out);
                    // An early EOF can race the client's processing of fragmented messages.
                    done.await(10, TimeUnit.SECONDS);
                }
                return null;
            });
            new Thread(serve, "volts-loopback").start();
            try {
                client.run(url(server));
            } finally {
                done.countDown();
                serve.get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void upgrade(Socket socket, DataOutputStream out, String expected, boolean negotiate) throws Exception {
        var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), US_ASCII));
        assert "GET /v1/ws HTTP/1.1".equals(reader.readLine());
        String key = null;
        boolean protocol = false;
        for (String line; !(line = reader.readLine()).isEmpty();) {
            String[] header = line.split(":", 2);
            if ("Sec-WebSocket-Key".equalsIgnoreCase(header[0])) key = header[1].trim();
            if ("Sec-WebSocket-Protocol".equalsIgnoreCase(header[0])) {
                protocol = header[1].trim().equals(expected);
            }
        }
        assert protocol && key != null;
        byte[] accept = MessageDigest.getInstance("SHA-1")
                .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(US_ASCII));
        out.writeBytes("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                + "Sec-WebSocket-Accept: " + Base64.getEncoder().encodeToString(accept) + "\r\n"
                + (negotiate ? "Sec-WebSocket-Protocol: " + expected + "\r\n" : "") + "\r\n");
    }

    static JsonObject readControl(Socket socket) throws IOException {
        return JsonParser.parseString(new String(readFrame(socket, 0x81), UTF_8)).getAsJsonObject();
    }

    static byte[] readFrame(Socket socket, int opcode) throws IOException {
        var in = new DataInputStream(socket.getInputStream());
        assert in.readUnsignedByte() == opcode;
        int size = in.readUnsignedByte();
        assert (size & 128) != 0 && (size & 127) < 127;
        size &= 127;
        if (size == 126) size = in.readUnsignedShort();
        var mask = in.readNBytes(4);
        var data = in.readNBytes(size);
        for (int i = 0; i < data.length; i++) data[i] ^= mask[i % 4];
        return data;
    }

    static void send(DataOutputStream out, int opcode, String body) throws IOException {
        send(out, opcode, body.getBytes(UTF_8));
    }

    static void send(DataOutputStream out, int opcode, byte[] data) throws IOException {
        out.writeByte(opcode);
        if (data.length < 126) out.writeByte(data.length);
        else if (data.length < 65536) {
            out.writeByte(126);
            out.writeShort(data.length);
        } else {
            out.writeByte(127);
            out.writeLong(data.length);
        }
        out.write(data);
    }

    static void run() throws Exception {
        String welcome = "{\"op\":\"WELCOME\",\"rid\":\"1\",\"version\":1}";
        exchange(true, null, out -> send(out, 0x81, welcome), uri -> {
            try (var session = VoltsSession.connect(uri, WAIT)) {
                assert session.welcome().get("version").getAsInt() == 1;
            }
        });
        exchange(true, "demo-token", out -> {
            send(out, 0x01, "{\"op\":\"WEL");
            send(out, 0x80, "COME\",\"rid\":\"1\",\"version\":1}");
            send(out, 0x81, "{\"op\":\"UPSERT\",\"key\":\"東京\"}");
            send(out, 0x88, "");
        }, uri -> {
            try (var session = VoltsSession.connect(uri, WAIT, "demo-token")) {
                session.welcome().remove("version");
                assert session.welcome().get("version").getAsInt() == 1;
                assert session.receive().get("key").getAsString().equals("東京");
                assert fails(IOException.class, session::receive).getMessage().contains("WebSocket closed");
            }
        });
        exchange(false, null, null, uri -> {
            var error = fails(IOException.class, () -> VoltsSession.connect(uri, WAIT));
            assert error.getMessage().contains("flux.json.v1");
        });
        exchange(true, null, out -> send(out, 0x81, welcome.replace(":1}", ":2}")), uri -> {
            var error = fails(IOException.class, () -> VoltsSession.connect(uri, WAIT));
            assert error.getMessage().contains("version 1");
        });
        exchange(true, null, out -> send(out, 0x82, welcome), uri -> {
            var error = fails(IOException.class, () -> VoltsSession.connect(uri, WAIT));
            assert error.getCause().getMessage().contains("text message");
        });
        exchange(true, null, out -> send(out, 0x81, " ".repeat(1_048_577)), uri -> {
            var error = fails(IOException.class, () -> VoltsSession.connect(uri, WAIT));
            assert error.getCause().getMessage().contains("size limit");
        });

        var channel = new WebSocketChannel();
        fails(TimeoutException.class, () -> channel.read(System.nanoTime() - 1));
        var refused = new IOException("connection refused");
        var wrapped = fails(IOException.class, () ->
                WebSocketChannel.await(CompletableFuture.failedFuture(refused), System.nanoTime() + WAIT.toNanos()));
        assert wrapped.getCause() == refused;

        // Interrupt a pending upgrade without relying on a race with the network timeout.
        try (var server = bind()) {
            Thread.currentThread().interrupt();
            fails(InterruptedException.class, () -> VoltsSession.connect(url(server), WAIT));
        }
    }
}
