import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import volts.wire.WireDecoder;

/** Starter flux.bin.v1 golden-frame conformance (R6.3). */
public final class VoltsWireConformance {
    private VoltsWireConformance() {}

    public static void main(String[] args) throws IOException {
        Path fixture = Path.of("fixtures/binary/golden-welcome.bin");
        byte[] frame = Files.readAllBytes(fixture);
        validate(frame);
        System.out.println("java_wire_conformance_ok bytes=" + frame.length);
    }

    static void validate(byte[] frame) {
        WireDecoder.Frame decoded = new WireDecoder.Frame();
        if (WireDecoder.decodeExact(frame, decoded) != null) {
            throw new IllegalStateException("wire validation failed");
        }
    }
}
