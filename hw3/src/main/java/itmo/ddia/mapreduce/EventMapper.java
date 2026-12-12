package itmo.ddia.mapreduce;

import itmo.ddia.model.Event;
import itmo.ddia.model.EventType;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.regex.Pattern;

public final class EventMapper extends Mapper<LongWritable, Text, Text, EventWritable> {

    private static final Pattern MONEY = Pattern.compile("-?[0-9]+(?:\\.[0-9]{1,2})?");
    private final Text type = new Text();
    private final EventWritable event = new EventWritable();

    private boolean parse(String line) {
        String[] fields = line.split(",", -1);
        if (fields.length != 5 || !MONEY.matcher(fields[4]).matches()) {
            return false;
        }

        try {
            if (Long.parseLong(fields[0]) <= 0 || Integer.parseInt(fields[1]) <= 0) {
                return false;
            }

            EventType known = EventType.valueOf(fields[2].toUpperCase(Locale.ROOT));

            LocalDateTime.parse(fields[3], Event.CSV_DATE);

            long cents = new BigDecimal(fields[4]).movePointRight(2).longValueExact();

            type.set(known.name().toLowerCase(Locale.ROOT));
            event.set(1, cents);

            return true;
        } catch (IllegalArgumentException | DateTimeParseException | ArithmeticException e) {
            return false;
        }
    }

    @Override
    protected void map(LongWritable offset, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString();
        if (offset.get() == 0 && Event.CSV_HEADER.equals(line)) {
            return;
        }

        if (parse(line)) {
            context.write(type, event);
        } else {
            context.getCounter(EventCounter.BAD_RECORDS).increment(1);
        }
    }
}
