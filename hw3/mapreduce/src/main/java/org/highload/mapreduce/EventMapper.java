package org.highload.mapreduce;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;
import java.time.Instant;

public class EventMapper extends Mapper<LongWritable, Text, Text, EventStatsWritable> {

    public enum EventCounters {
        MALFORMED_ROWS,
        VALID_ROWS,
        HEADER_ROWS
    }

    private static final String HEADER = "event_id,user_id,type,produced_at,amount";
    private final Text outputKey = new Text();
    private final EventStatsWritable outputValue = new EventStatsWritable();

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (key.get() == 0 && HEADER.equals(line)) {
            context.getCounter(EventCounters.HEADER_ROWS)
                    .increment(1);
            return;
        }

        String[] fields = line.split(",", -1);

        if (fields.length != 5) {
            incrementMalformed(context);
            return;
        }

        String type;
        long amount;

        try {
            long eventId = Long.parseLong(fields[0].trim());
            long userId = Long.parseLong(fields[1].trim());

            type = fields[2].trim();
            Instant.parse(fields[3].trim());
            amount = Long.parseLong(fields[4].trim());

            if (eventId <= 0
                    || userId <= 0
                    || amount < 0
                    || !isValidType(type)) {

                incrementMalformed(context);
                return;
            }

        } catch (IllegalArgumentException |
                 java.time.DateTimeException e) {

            incrementMalformed(context);
            return;
        }

        outputKey.set(type);
        outputValue.set(1L, amount);

        context.write(outputKey, outputValue);

        context.getCounter(EventCounters.VALID_ROWS)
                .increment(1);
    }

    private boolean isValidType(String type) {
        return "page_view".equals(type)
                || "add_to_cart".equals(type)
                || "purchase".equals(type);
    }

    private void incrementMalformed(Context context) {
        context.getCounter(EventCounters.MALFORMED_ROWS)
                .increment(1);
    }

}
