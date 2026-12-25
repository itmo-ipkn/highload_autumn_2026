import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Random;

/** Reproducible, headerless, ASCII CSV. Diagnostics go to stderr, data go to stdout. */
public class Generate {
    private static final String[] TYPES = {"view", "click", "add_to_cart", "purchase", "refund"};

    public static void main(String[] args) throws Exception {
        long target = 216L * 1024 * 1024;
        Random r = new Random(2026);
        long bytes = 0, id = 0, malformed = 0;
        try (var out = new BufferedWriter(new OutputStreamWriter(System.out, StandardCharsets.US_ASCII), 65536)) {
            while (bytes < target) {
                id++;
                String line;
                if (id % 10000 == 0) {
                    line = id + ",broken\n";
                    malformed++;
                } else {
                    int user = r.nextInt(100000) + 1;
                    int type = r.nextInt(TYPES.length);
                    String time = Instant.ofEpochSecond(1767225600L + id).toString();
                    int cents = type < 2 ? 0 : r.nextInt(250000) + 1;
                    line = id + "," + user + "," + TYPES[type] + "," + time + "," +
                            (cents / 100) + "." + (cents / 10 % 10) + (cents % 10) + "\n";
                }
                out.write(line);
                bytes += line.length();
            }
        }
        System.err.printf("bytes=%d rows=%d malformed=%d valid=%d%n", bytes, id, malformed, id - malformed);
    }
}
