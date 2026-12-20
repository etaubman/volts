import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;

/** Starter flux.bin.v1 golden-frame conformance (R6.3). */
public final class VoltsWireConformance {
    private VoltsWireConformance() {}

    public static void main(String[] args) throws IOException {
        Path fixture = Path.of("fixtures/binary/golden-welcome.bin");
        byte[] frame = Files.readAllBytes(fixture);
        ByteBuffer buf = ByteBuffer.wrap(frame).order(ByteOrder.BIG_ENDIAN);
        int total = buf.getInt();
        if (total != frame.length) {
            throw new IllegalStateException("length mismatch");
        }
        byte major = buf.get();
        byte cmd = buf.get();
        if (major != 1 || cmd != 2) {
            throw new IllegalStateException("expected v1 WELCOME");
        }
        if (frame.length < 40) {
            throw new IllegalStateException("frame too short");
        }
        String payload = new String(frame);
        if (!payload.contains("\"WELCOME\"")) {
            throw new IllegalStateException("payload missing WELCOME");
        }
        System.out.println("java_wire_conformance_ok bytes=" + frame.length);
    }
}