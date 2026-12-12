package itmo.ddia.generator;

import itmo.ddia.model.Event;
import itmo.ddia.model.EventType;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.Random;

public class EventGenerator {

    private static final long FILE_SIZE = 256L * 1024 * 1024;

    private static final int USER_COUNT = 100_000;

    private static final int BROKEN_LINE_INTERVAL = 1000;

    private static final int BUFFER_SIZE = 64 * 1024;

    private static final Random RANDOM = new Random(42);

    private static final EventType[] EVENT_TYPES = EventType.values();

    private static final LocalDateTime START_DATE = LocalDateTime.of(2026, 9, 1, 0, 0);

    private static final int PERIOD_SECONDS = 91 * 24 * 60 * 60;

    private static BigDecimal generateAmount(EventType type) {
        return switch (type) {
            case VIEW, CLICK -> BigDecimal.ZERO.setScale(2);
            case ADD_TO_CART, PURCHASE, REFUND -> BigDecimal.valueOf(RANDOM.nextLong(100, 1_500_001), 2);
        };
    }

    private static LocalDateTime generateDateTime() {
        return START_DATE.plusSeconds(
                RANDOM.nextInt(PERIOD_SECONDS)
        );
    }

    private static Event generateEvent(long eventId) {
        int userId = RANDOM.nextInt(1, USER_COUNT + 1);

        EventType type = EVENT_TYPES[RANDOM.nextInt(EVENT_TYPES.length)];

        return new Event(
                eventId,
                userId,
                type,
                generateDateTime(),
                generateAmount(type)
        );
    }

    private static String generateBrokenLine(long eventId) {
        int errorType = RANDOM.nextInt(5);

        return switch (errorType) {
            case 0 -> eventId + ",,click,2026-09-10 12:00:00,0.00";
            case 1 -> eventId + ",123,purchase,2026-09-10 12:00:00,abc";
            case 2 -> eventId + ",123,view,invalid_date,0.00";
            case 3 -> eventId + ",123,unknown,2026-09-10 12:00:00,100.00";
            default -> eventId + ",123,purchase";
        };
    }

    public static void generateFile(Path outputPath) throws IOException {
        long eventId = 1;
        long writtenBytes = 0;
        long validRecords = 0;
        long brokenRecords = 0;

        Files.createDirectories(outputPath.toAbsolutePath().getParent());

        try (BufferedOutputStream output = new BufferedOutputStream(Files.newOutputStream(outputPath), BUFFER_SIZE)) {
            byte[] headerBytes = (Event.CSV_HEADER + "\n").getBytes(StandardCharsets.UTF_8);

            output.write(headerBytes);
            writtenBytes += headerBytes.length;

            while (writtenBytes < FILE_SIZE) {
                boolean isBroken = eventId % BROKEN_LINE_INTERVAL == 0;

                String line = isBroken ? generateBrokenLine(eventId) : generateEvent(eventId).toCsv();

                byte[] lineBytes = (line + "\n").getBytes(StandardCharsets.UTF_8);

                if (writtenBytes + lineBytes.length > FILE_SIZE) {
                    break;
                }

                output.write(lineBytes);
                writtenBytes += lineBytes.length;

                if (isBroken) {
                    brokenRecords++;
                } else {
                    validRecords++;
                }

                eventId++;
            }
        }

        if (Files.size(outputPath) != writtenBytes) {
            throw new IOException("File size mismatch");
        }

        System.out.println("=== Generation completed ===");

        System.out.printf("File: %s%n", outputPath);
        System.out.printf("File size: %d bytes%n", writtenBytes);
        System.out.printf("File size: %.4f MiB%n",
                writtenBytes / (1024.0 * 1024.0));

        System.out.printf("Total records: %d%n",
                validRecords + brokenRecords);

        System.out.printf("Valid records: %d%n", validRecords);
        System.out.printf("Broken records: %d%n", brokenRecords);
    }
}
