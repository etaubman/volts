import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/** Starter flux.bin.v1 golden-frame conformance (R6.3). */
public final class VoltsWireConformance {
    private VoltsWireConformance() {}

    public static void main(String[] args) throws IOException {
        Path fixture = Path.of("fixtures/binary/golden-welcome.bin");
        byte[] frame = Files.readAllBytes(fixture);
        validate(frame);
        System.out.println("java_wire_conformance_ok bytes=" + frame.length);
    }

    /** This fixed WELCOME fixture has a 40-byte header, a zero extension length and a JSON payload. */
    static void validate(byte[] frame) {
        if (frame.length < 44) throw new IllegalStateException("frame too short");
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
        if (buf.getInt(40) != 0) throw new IllegalStateException("expected no extensions");
        String payload = new String(frame, 44, frame.length - 44, StandardCharsets.UTF_8);
        if (!payload.contains("\"WELCOME\"")) {
            throw new IllegalStateException("payload missing WELCOME");
        }
    }
}
