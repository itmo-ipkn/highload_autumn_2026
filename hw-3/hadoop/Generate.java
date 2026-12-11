import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

public class Generate {
    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]);
        long target = Long.parseLong(args[1]);
        Files.createDirectories(directory);
        Path temporary = directory.resolve("events.csv.tmp");
        String[] types = {"view", "click", "add_to_cart", "purchase", "refund"};
        Map<String, long[]> totals = new TreeMap<>();
        long bytes = 0;
        long rows = 0;
        long malformed = 0;
        try (BufferedWriter writer = Files.newBufferedWriter(temporary, StandardCharsets.US_ASCII)) {
            while (bytes < target) {
                rows++;
                String type = types[(int) (rows % types.length)];
                long cents = rows % 5 < 2 ? 0 : (rows * 37) % 100000;
                String line;
                if (rows % 50000 == 0) {
                    line = "broken,row\n";
                    malformed++;
                } else {
                    line = rows + "," + (rows % 100000 + 1) + "," + type
                        + ",2026-10-01T12:00:00Z," + cents / 100 + "."
                        + (cents % 100 < 10 ? "0" : "") + cents % 100 + "\n";
                    long[] total = totals.computeIfAbsent(type, key -> new long[2]);
                    total[0]++;
                    total[1] += cents;
                }
                writer.write(line);
                bytes += line.length();
            }
        }
        Files.move(temporary, directory.resolve("events.csv"), java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        try (BufferedWriter writer = Files.newBufferedWriter(directory.resolve("expected.tsv"))) {
            for (Map.Entry<String, long[]> entry : totals.entrySet()) {
                writer.write(entry.getKey() + "\t" + entry.getValue()[0] + "\t" + entry.getValue()[1] + "\n");
            }
        }
        Files.writeString(directory.resolve("generation.txt"),
            "bytes=" + bytes + "\nrows=" + rows + "\nmalformed=" + malformed + "\n");
    }
}
