package ru.hse.hw.events;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

/**
 * MapReduce-задача: считает количество событий каждого типа и суммарный amount.
 *
 * Вход: CSV со строками вида  event_id,user_id,type,produced_at,amount
 * Выход: type \t count \t total_amount
 *
 * Битые строки (не 5 полей, нечисловые значения, пустой тип) пропускаются
 * и учитываются счётчиком BAD_RECORDS. Работа с combiner-ом и без управляется
 * флагом -Djob.enable.combiner=true|false (см. run()).
 */
public class EventTypeAmountJob {

  public enum EventCounters {
    /** Пропущенные (битые) строки. */
    BAD_RECORDS,
    /** Строки, успешно разобранные маппером. */
    GOOD_RECORDS
  }

  public static class EventsMapper extends Mapper<LongWritable, Text, Text, SumWritable> {

    private final Text typeKey = new Text();
    private final SumWritable sumValue = new SumWritable();

    @Override
    public void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {

      String line = value.toString();
      // Пропускаем заголовок, если генератор его написал
      if (key.get() == 0 && line.startsWith("event_id")) {
        return;
      }

      String[] parts = line.split(",", -1);
      if (parts.length != 5) {
        context.getCounter(EventCounters.BAD_RECORDS).increment(1);
        return;
      }

      String type = parts[2].trim();
      if (type.isEmpty()) {
        context.getCounter(EventCounters.BAD_RECORDS).increment(1);
        return;
      }

      long userId;
      double amount;
      try {
        userId = Long.parseLong(parts[1].trim());
        amount = Double.parseDouble(parts[4].trim());
      } catch (NumberFormatException nfe) {
        context.getCounter(EventCounters.BAD_RECORDS).increment(1);
        return;
      }

      typeKey.set(type);
      sumValue.set(1L, (long) Math.round(amount * 100)); // копейки, чтобы суммировать без float-ошибок
      context.write(typeKey, sumValue);
      context.getCounter(EventCounters.GOOD_RECORDS).increment(1);
    }
  }

  public static class SumReducer extends Reducer<Text, SumWritable, Text, Text> {

    private final Text outValue = new Text();

    @Override
    public void reduce(Text key, Iterable<SumWritable> values, Context context)
        throws IOException, InterruptedException {
      long count = 0;
      long totalCents = 0;
      for (SumWritable v : values) {
        count += v.getCount();
        totalCents += v.getAmountCents();
      }
      outValue.set(count + "\t" + formatCents(totalCents));
      context.write(key, outValue);
    }
  }

  private static String formatCents(long cents) {
    return String.format("%d.%02d", cents / 100, Math.abs(cents % 100));
  }

  /**
   * Writable-значение: (количество, сумма в копейках).
   * Combiner-ом выступает сам SumReducer — операция (count, sum) ассоциативна.
   */
  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    GenericOptionsParser parser = new GenericOptionsParser(conf, args);
    String[] remaining = parser.getRemainingArgs();
    if (remaining.length < 2) {
      System.err.println("Usage: EventTypeAmountJob [-Djob.enable.combiner=true|false] <in> <out>");
      System.exit(2);
    }

    boolean useCombiner = conf.getBoolean("job.enable.combiner", true);

    Job job = Job.getInstance(conf, "event-type-amount");
    job.setJarByClass(EventTypeAmountJob.class);
    job.setMapperClass(EventsMapper.class);
    job.setReducerClass(SumReducer.class);

    if (useCombiner) {
      // Combiner обязан выдавать те же типы, что mapper: (Text, SumWritable)
      job.setCombinerClass(SumCombiner.class);
    }

    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(SumWritable.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(Text.class);

    FileInputFormat.addInputPath(job, new Path(remaining[0]));
    FileOutputFormat.setOutputPath(job, new Path(remaining[1]));

    boolean ok = job.waitForCompletion(true);
    System.out.println("enable.combiner=" + useCombiner);
    System.exit(ok ? 0 : 1);
  }
}
