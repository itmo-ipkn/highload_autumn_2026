package ru.hse.hw.events;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

/**
 * Значение для map-выхода: количество событий + суммарный amount (в копейках).
 * Реализует Writable вручную, без зависимостей; комбинируется ассоциативно,
 * поэтому тот же класс редьюсера используется как combiner.
 */
public class SumWritable implements Writable {

  private long count;
  private long amountCents;

  public SumWritable() {
  }

  public void set(long count, long amountCents) {
    this.count = count;
    this.amountCents = amountCents;
  }

  public long getCount() {
    return count;
  }

  public long getAmountCents() {
    return amountCents;
  }

  @Override
  public void write(DataOutput out) throws IOException {
    out.writeLong(count);
    out.writeLong(amountCents);
  }

  @Override
  public void readFields(DataInput in) throws IOException {
    count = in.readLong();
    amountCents = in.readLong();
  }
}
