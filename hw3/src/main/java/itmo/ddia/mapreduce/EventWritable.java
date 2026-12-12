package itmo.ddia.mapreduce;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.math.BigDecimal;

public final class EventWritable implements Writable {

    private long count;
    private long amount;

    public EventWritable() {
    }

    private EventWritable(long count, long amount) {
        set(count, amount);
    }

    void set(long count, long amount) {
        this.count = count;
        this.amount = amount;
    }

    static EventWritable sum(Iterable<EventWritable> values) {
        long count = 0;
        long amount = 0;
        for (EventWritable value : values) {
            count = Math.addExact(count, value.count);
            amount = Math.addExact(amount, value.amount);
        }

        return new EventWritable(count, amount);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(count);
        out.writeLong(amount);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        set(in.readLong(), in.readLong());
    }

    @Override
    public String toString() {
        return count + "\t" + BigDecimal.valueOf(amount, 2).toPlainString();
    }
}
