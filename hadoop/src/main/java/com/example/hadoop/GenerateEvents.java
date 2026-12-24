package com.example.hadoop;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;

/**
 * Generates a >200 MiB CSV of events with the schema:
 *   event_id,user_id,type,produced_at,amount
 *
 * ~1% of the lines are deliberately malformed so that the MapReduce
 * custom counter can be demonstrated.
 */
public final class GenerateEvents {

    private static final String[] DAYS = buildDays();
    private static final String[] TYPES = {"view", "view", "view", "view", "view",
                                           "click", "click", "click",
                                           "add_to_cart", "add_to_cart",
                                           "purchase", "purchase", "refund"};

    public static void main(String[] args) throws Exception {
        Path out = new File(args.length > 0 ? args[0] : "/data/events.csv").toPath();
        long targetBytes = args.length > 1 ? Long.parseLong(args[1]) : 205L * 1024 * 1024;
        long seed = args.length > 2 ? Long.parseLong(args[2]) : 42L;

        Files.createDirectories(out.toAbsolutePath().getParent());
        Random rnd = new Random(seed);
        byte[] buf = new byte[1024 * 1024];
        StringBuilder line = new StringBuilder(96);

        long totalWritten = 0;
        int bufPos = 0;
        long lines = 0;
        long malformed = 0;
        long eventId = 100_000_000_000L;

        // Time spread over 92 days starting 2026-07-01
        long timeSpanSec = 92L * 24 * 3600;

        try (OutputStream os = new BufferedOutputStream(new FileOutputStream(out.toFile()), 1024 * 1024)) {
            while (totalWritten < targetBytes) {
                line.setLength(0);
                long id = eventId++;
                long userId = 1 + Math.floorMod(rnd.nextLong(), 100_000L);
                String type = TYPES[rnd.nextInt(TYPES.length)];
                long secOfSpan = Math.floorMod(rnd.nextLong(), timeSpanSec);
                int dayIdx = (int) (secOfSpan / 86400);
                int secOfDay = (int) (secOfSpan % 86400);
                long amountCents;
                if (type.equals("view") || type.equals("click")) {
                    amountCents = 0;
                } else {
                    // lognormal-ish, 1.00 .. ~99999.99
                    double v = Math.exp(3.4 + 1.3 * rnd.nextGaussian());
                    amountCents = Math.min(9_999_999_999L, Math.max(100L, Math.round(v * 100.0)));
                }

                line.append(id).append(',').append(userId).append(',').append(type).append(',')
                    .append(DAYS[dayIdx]).append(formatSec(secOfDay)).append(',')
                    .append(formatCents(amountCents));

                // ~1% broken lines of different kinds
                int bad = rnd.nextInt(1000);
                if (bad == 0) {
                    line.append(",EXTRA_FIELD");
                    malformed++;
                } else if (bad == 1) {
                    int at = line.lastIndexOf(",");
                    line.setLength(at + 1);
                    line.append("not_a_number");
                    malformed++;
                } else if (bad == 2) {
                    line.setLength(0);
                    line.append("GARBAGE_LINE_").append(id);
                    malformed++;
                } else if (bad == 3) {
                    int start = line.indexOf(",", line.indexOf(",") + 1);
                    int end = line.indexOf(",", start + 1);
                    line.replace(start + 1, end, "unknown_type");
                    malformed++;
                } else if (bad == 4) {
                    line.append(",-12.50");
                    malformed++;
                }
                line.append('\n');

                byte[] bytes = line.toString().getBytes(StandardCharsets.UTF_8);
                if (bufPos + bytes.length > buf.length) {
                    os.write(buf, 0, bufPos);
                    bufPos = 0;
                }
                System.arraycopy(bytes, 0, buf, bufPos, bytes.length);
                bufPos += bytes.length;
                totalWritten += bytes.length;
                lines++;
            }
            if (bufPos > 0) {
                os.write(buf, 0, bufPos);
            }
        }

        long size = Files.size(out);
        System.out.println("Generated " + out + ": " + size + " bytes (" +
                String.format("%.2f", size / 1024.0 / 1024.0) + " MiB), " +
                lines + " lines, " + malformed + " intentionally malformed (~" +
                String.format("%.2f", 100.0 * malformed / lines) + "%)");
        System.out.println("Days covered=" + DAYS.length + ", target=" + targetBytes + " bytes");
    }

    private static String[] buildDays() {
        String[] days = new String[92];
        String[] months = {"07", "08", "09"};
        int[] lengths = {31, 31, 30};
        int idx = 0;
        for (int m = 0; m < months.length; m++) {
            for (int d = 1; d <= lengths[m]; d++) {
                days[idx++] = "2026-" + months[m] + "-" + (d < 10 ? "0" : "") + d + "T";
            }
        }
        return days;
    }

    private static String formatSec(int s) {
        int h = s / 3600;
        int m = (s % 3600) / 60;
        int sec = s % 60;
        return two(h) + ":" + two(m) + ":" + two(sec);
    }

    private static String formatCents(long cents) {
        long rub = cents / 100;
        long kop = cents % 100;
        StringBuilder sb = new StringBuilder(16);
        sb.append(rub).append('.');
        if (kop < 10) sb.append('0');
        sb.append(kop);
        return sb.toString();
    }

    private static String two(int v) {
        return v < 10 ? "0" + v : String.valueOf(v);
    }
}
