import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

/** Exercise the standalone binary checker with the same fixture as the native SDKs. */
public final class WireTest {
    private static void reject(byte[] bytes) {
        try {
            VoltsWireConformance.validate(bytes);
            throw new AssertionError("Accepted invalid WELCOME fixture");
        } catch (IllegalStateException expected) { }
    }

    public static void main(String[] args) throws Exception {
        var golden = Files.readAllBytes(Path.of("fixtures/binary/golden-welcome.bin"));
        VoltsWireConformance.validate(golden);
        reject(Arrays.copyOf(golden, 43));
        int marker = new String(golden, StandardCharsets.ISO_8859_1).indexOf("WELCOME");
        for (int index : new int[] {3, 4, 5, 43, marker}) {
            var changed = golden.clone();
            changed[index] ^= 1;
            reject(changed);
        }
    }
}
