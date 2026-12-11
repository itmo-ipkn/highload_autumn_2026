package lab;

import org.apache.hadoop.io.Writable;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public class CountSum implements Writable {
    private long count;
    private long cents;

    public CountSum() {}

    public void set(long count, long cents) { this.count = count; this.cents = cents; }
    public long getCount() { return count; }
    public long getCents() { return cents; }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(count);
        out.writeLong(cents);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        count = in.readLong();
        cents = in.readLong();
    }
}