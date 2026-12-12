package lab;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Locale;
import java.util.Random;

public class EventGenerator {

    private static final String[] TYPES = {"view", "click", "add_to_cart", "purchase", "refund"};
    private static final double[] CUM = {0.60, 0.85, 0.93, 0.98, 1.00};

    public static void main(String[] args) throws IOException {
        long targetBytes = Long.parseLong(args[0]) * 1024L * 1024L;
        Random rnd = new Random(42);
        Instant start = Instant.parse("2024-01-01T00:00:00Z");
        long periodSeconds = 90L * 24 * 3600;

        OutputStream out = new BufferedOutputStream(System.out, 1 << 20);
        long written = 0;
        long id = 1;

        while (written < targetBytes) {
            String line;
            if (rnd.nextInt(200) == 0) {
                line = brokenLine(id, rnd);
            } else {
                double p = rnd.nextDouble();
                int t = 0;
                while (p > CUM[t]) t++;
                String type = TYPES[t];

                double amount = (t <= 1) ? 0.0 : Math.exp(3 + 0.8 * rnd.nextGaussian());
                long userId = 1 + rnd.nextInt(100_000);
                String ts = start.plusSeconds((long) (rnd.nextDouble() * periodSeconds)).toString();
                line = id + "," + userId + "," + type + "," + ts + ","
                        + String.format(Locale.ROOT, "%.2f", amount);
            }
            byte[] bytes = (line + "\n").getBytes(StandardCharsets.UTF_8);
            out.write(bytes);
            written += bytes.length;
            id++;
        }
        out.flush();
    }

    private static String brokenLine(long id, Random rnd) {
        int kind = rnd.nextInt(4);
        if (kind == 0) {
            return id + ",42,click,2024-01-05T10:00:00Z";
        } else if (kind == 1) {
            return id + ",42,purchase,2024-01-05T10:00:00Z,abc";
        } else if (kind == 2) {
            return id + ",user_x,view,2024-01-05T10:00:00Z,0.00";
        } else {
            return id + ",42,,2024-01-05T10:00:00Z,5.00";
        }
    }
}