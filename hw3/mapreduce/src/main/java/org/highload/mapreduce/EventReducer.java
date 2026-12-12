package org.highload.mapreduce;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class EventReducer extends Reducer<Text, EventStatsWritable, Text, EventStatsWritable> {

    private final EventStatsWritable result = new EventStatsWritable();

    @Override
    protected void reduce(Text key, Iterable<EventStatsWritable> values, Context context) throws IOException, InterruptedException {
        long totalCount = 0;
        long totalAmount = 0;

        for (EventStatsWritable value : values) {
            totalCount += value.getCount();
            totalAmount += value.getAmount();
        }

        result.set(totalCount, totalAmount);
        context.write(key, result);
    }

}
