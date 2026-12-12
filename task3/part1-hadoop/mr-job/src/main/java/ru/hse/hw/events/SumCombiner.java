package ru.hse.hw.events;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Combiner: локально в маппере суммирует (count, amountCents).
 * ВАЖНО: типы выхода совпадают с выходом маппера (Text, SumWritable),
 * иначе Hadoop падает с "wrong value class".
 * Финальный SumReducer в EventTypeAmountJob форматирует результат в Text.
 */
public class SumCombiner extends Reducer<Text, SumWritable, Text, SumWritable> {

  private final SumWritable out = new SumWritable();

  @Override
  public void reduce(Text key, Iterable<SumWritable> values, Context context)
      throws IOException, InterruptedException {
    long count = 0;
    long cents = 0;
    for (SumWritable v : values) {
      count += v.getCount();
      cents += v.getAmountCents();
    }
    out.set(count, cents);
    context.write(key, out);
  }
}
