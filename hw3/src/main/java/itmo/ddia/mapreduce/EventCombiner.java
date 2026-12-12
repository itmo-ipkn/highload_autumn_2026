package itmo.ddia.mapreduce;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public final class EventCombiner extends Reducer<Text, EventWritable, Text, EventWritable> {

    @Override
    protected void reduce(Text type, Iterable<EventWritable> values, Context context)
            throws IOException, InterruptedException {
        context.write(type, EventWritable.sum(values));
    }
}
