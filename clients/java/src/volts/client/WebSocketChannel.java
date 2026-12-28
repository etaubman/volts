package volts.client;

import java.io.IOException;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Bridge JDK callbacks to the blocking reader. Demand is per callback, so
 * fragmented messages require additional requests as each part arrives.
 * After a complete message, the reader refills demand up to the prefetch window.
 */
final class WebSocketChannel implements WebSocket.Listener, VoltsSession.Channel {
    private record Input(String text, IOException failure) {}

    private final int prefetchMessages;
    private final int prefetchChars;
    // Leave one slot for a terminal error following the last complete message.
    private final ArrayBlockingQueue<Input> inbox;
    private final StringBuilder fragments = new StringBuilder();
    private int queuedChars;
    WebSocket socket;

    WebSocketChannel() {
        this(1, 0);
    }

    WebSocketChannel(int prefetchMessages, int prefetchChars) {
        int window = prefetchMessages < 1 ? 1 : prefetchMessages;
        this.prefetchMessages = window;
        this.prefetchChars = prefetchChars;
        this.inbox = new ArrayBlockingQueue<>(window + 1);
    }

    @Override public void onOpen(WebSocket ws) {
        refillDemand(ws);
    }

    @Override public CompletionStage<?> onText(WebSocket ws, CharSequence text, boolean last) {
        if (text.length() > 1_048_576 - fragments.length()) {
            onError(ws, new IOException("Volts message exceeds size limit"));
        } else {
            fragments.append(text);
            if (last) {
                String message = fragments.toString();
                fragments.setLength(0);
                queuedChars += message.length();
                inbox.add(new Input(message, null));
                refillDemand(ws);
            } else {
                ws.request(1);
            }
        }
        return null;
    }

    @Override public CompletionStage<?> onBinary(WebSocket ws, ByteBuffer bytes, boolean last) {
        onError(ws, new IOException("Expected a text message"));
        return null;
    }

    @Override public void onError(WebSocket ws, Throwable error) {
        inbox.offer(new Input(null, new IOException("WebSocket failure", error)));
        ws.abort();
    }

    @Override public CompletionStage<?> onClose(WebSocket ws, int status, String reason) {
        inbox.offer(new Input(null, new IOException("WebSocket closed (" + status + ") " + reason)));
        return null;
    }

    @Override public void send(String text, long deadline)
            throws IOException, InterruptedException, TimeoutException {
        await(socket.sendText(text, true), deadline);
    }

    @Override public String read(long deadline)
            throws IOException, InterruptedException, TimeoutException {
        long remaining = deadline - System.nanoTime();
        Input frame = remaining > 0 ? inbox.poll(remaining, TimeUnit.NANOSECONDS) : null;
        if (frame == null) throw new TimeoutException("No Volts response before deadline");
        if (frame.failure != null) throw frame.failure;
        if (frame.text != null) queuedChars -= frame.text.length();
        refillDemand(socket);
        return frame.text;
    }

    private void refillDemand(WebSocket ws) {
        if (ws == null) return;
        int budget = prefetchChars;
        for (int n = inbox.size(); n < prefetchMessages; n++) {
            if (budget > 0 && queuedChars >= budget) break;
            ws.request(1);
        }
    }

    static <T> T await(CompletableFuture<T> future, long deadline)
            throws IOException, InterruptedException, TimeoutException {
        try {
            return future.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException error) {
            throw new IOException("WebSocket failure", error.getCause());
        }
    }

    @Override public void close() {
        socket.abort();
    }
}