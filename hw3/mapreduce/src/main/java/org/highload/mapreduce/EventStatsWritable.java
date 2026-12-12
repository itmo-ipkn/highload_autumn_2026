package org.highload.mapreduce;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class EventStatsWritable implements Writable {

    private long count;
    private long amount;

    public long getCount() {
        return count;
    }

    public long getAmount() {
        return amount;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(count);
        out.writeLong(amount);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        count = in.readLong();
        amount = in.readLong();
    }

    @Override
    public String toString() {
        return count + "\t" + amount;
    }

    public void set(long count, long amount) {
        this.count = count;
        this.amount = amount;
    }
}
