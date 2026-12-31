import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import com.google.gson.*;

public class RoundTrip {
    public static void main(String[] args) throws Exception {
        if (!TopicRecord.TOPIC.equals("desk.orders") || !TopicRecord.VERSION.equals("1.0.0"))
            throw new AssertionError("binding");
        var reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = reader.readLine()) != null) {
            try {
                var row = TopicRecord.decode(JsonParser.parseString(line).getAsJsonObject(), "A");
                System.out.println(row.encode());
            } catch (IllegalArgumentException expected) {
                System.out.println("null");
            }
        }
    }
}
