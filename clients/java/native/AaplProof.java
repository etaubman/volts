import io.volts.example.MessageHeaderDecoder;
import io.volts.example.MessageHeaderEncoder;
import io.volts.example.QuoteDecoder;
import io.volts.example.QuoteEncoder;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.agrona.concurrent.UnsafeBuffer;

/** Validate and reproduce the supplied quote using only its upstream-generated classes. */
public final class AaplProof {
    private static void check(boolean ok) {
        if (!ok) throw new AssertionError("Unexpected AAPL fixture");
    }

    public static void main(String[] args) throws Exception {
        byte[] supplied = Files.readAllBytes(Path.of(args[0]));
        check(supplied.length == 40);
        var header = new MessageHeaderDecoder();
        var decoded = new QuoteDecoder().wrapAndApplyHeader(new UnsafeBuffer(supplied), 0, header);
        check(header.blockLength() == 32 && header.schemaId() == 71 && header.templateId() == 1
                && header.version() == 0);
        check(decoded.symbol().equals("AAPL"));
        check(BigDecimal.valueOf(decoded.bid(), 6).toPlainString().equals("100.250000"));
        check(BigDecimal.valueOf(decoded.ask(), 6).toPlainString().equals("100.270000"));
        check(decoded.eventTime() == 9_007_199_254_740_993L);

        byte[] generated = new byte[MessageHeaderEncoder.ENCODED_LENGTH + QuoteEncoder.BLOCK_LENGTH];
        new QuoteEncoder().wrapAndApplyHeader(new UnsafeBuffer(generated), 0, new MessageHeaderEncoder())
                .symbol("AAPL").bid(100_250_000).ask(100_270_000).eventTime(9_007_199_254_740_993L);
        check(Arrays.equals(generated, supplied));
        Files.write(Path.of(args[1]), generated);
        System.out.println("Generated Java AAPL codec verified all 40 bytes");
    }
}
