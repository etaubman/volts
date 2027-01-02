import com.google.gson.JsonParser;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.time.Duration;
import volts.client.VoltsSession;

public class Frames {
    public static void main(String[] args) throws Exception {
        String token = args[1].isEmpty() ? null : args[1];
        try (var client = VoltsSession.connectStreams(URI.create(args[0]), Duration.ofSeconds(8), token);
             var input = new BufferedReader(new InputStreamReader(System.in))) {
            System.out.println(client.welcome());
            for (String line; (line = input.readLine()) != null;) {
                if (!line.isEmpty()) client.sendFrame(JsonParser.parseString(line).getAsJsonObject());
                try {
                    System.out.println(client.receiveFrame());
                } catch (VoltsSession.BrokerException error) {
                    System.out.println(error.frame);
                }
            }
        } catch (VoltsSession.BrokerException error) {
            System.out.println(error.frame);
        }
    }
}
