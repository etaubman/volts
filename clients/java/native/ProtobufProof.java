import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.volts.protobuf.QuoteOuterClass;
import org.volts.protobuf.layout_579df44b12282fb214a034fa389bc3ec1ada01345bd66a0527a666a0b983d03f.Aapl;

/** Compile both fixed templates in one pool and verify the frozen integer values. */
public final class ProtobufProof {
    public static void main(String[] args) throws Exception {
        var bytes = Files.readAllBytes(Path.of(args[0]));
        var acme = QuoteOuterClass.Quote.parseFrom(bytes);
        if (!acme.getSymbol().equals("ACME") || acme.getSize() != 9_007_199_254_740_993L
                || acme.getPrice() != 1_234_500L || !Arrays.equals(bytes, acme.toByteArray()))
            throw new AssertionError("ACME mismatch");
        var aapl = Aapl.Quote.newBuilder().setSymbol("AAPL").setBid(100_250_000L)
                .setAsk(100_270_000L).setEventTime(9_007_199_254_740_993L).build();
        System.out.println(acme.getDescriptorForType().getFullName());
        System.out.println(aapl.getDescriptorForType().getFullName());
        Files.write(Path.of(args[1]), aapl.toByteArray());
    }
}
