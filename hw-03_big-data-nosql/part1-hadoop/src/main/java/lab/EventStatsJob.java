package lab;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.format.DateTimeParseException;

public class EventStatsJob {

    public enum Quality { GOOD_RECORDS, BAD_RECORDS }

    public static class EventMapper extends Mapper<LongWritable, Text, Text, CountSum> {
        private final Text outKey = new Text();
        private final CountSum outValue = new CountSum();

        @Override
        protected void map(LongWritable offset, Text line, Context ctx)
                throws IOException, InterruptedException {
            String[] f = line.toString().split(",", -1);
            if (f.length != 5 || f[2].trim().isEmpty()) {
                ctx.getCounter(Quality.BAD_RECORDS).increment(1);
                return;
            }
            long cents;
            try {
                Long.parseLong(f[1].trim());
                Instant.parse(f[3].trim());
                cents = new BigDecimal(f[4].trim())
                        .setScale(2, RoundingMode.HALF_UP)
                        .unscaledValue().longValueExact();
            } catch (NumberFormatException | DateTimeParseException | ArithmeticException e) {
                ctx.getCounter(Quality.BAD_RECORDS).increment(1);
                return;
            }
            ctx.getCounter(Quality.GOOD_RECORDS).increment(1);
            outKey.set(f[2].trim());
            outValue.set(1, cents);
            ctx.write(outKey, outValue);
        }
    }

    public static class SumCombiner extends Reducer<Text, CountSum, Text, CountSum> {
        private final CountSum result = new CountSum();

        @Override
        protected void reduce(Text key, Iterable<CountSum> values, Context ctx)
                throws IOException, InterruptedException {
            long count = 0, cents = 0;
            for (CountSum v : values) { count += v.getCount(); cents += v.getCents(); }
            result.set(count, cents);
            ctx.write(key, result);
        }
    }

    public static class SumReducer extends Reducer<Text, CountSum, Text, Text> {
        @Override
        protected void reduce(Text key, Iterable<CountSum> values, Context ctx)
                throws IOException, InterruptedException {
            long count = 0, cents = 0;
            for (CountSum v : values) { count += v.getCount(); cents += v.getCents(); }
            String amount = BigDecimal.valueOf(cents, 2).toPlainString();
            ctx.write(key, new Text(count + "\t" + amount));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Использование: lab.EventStatsJob <input> <output> <useCombiner: true|false>");
            System.exit(2);
        }
        boolean useCombiner = Boolean.parseBoolean(args[2]);

        Job job = Job.getInstance(new Configuration(), "event-stats (combiner=" + useCombiner + ")");
        job.setJarByClass(EventStatsJob.class);
        job.setMapperClass(EventMapper.class);
        if (useCombiner) job.setCombinerClass(SumCombiner.class);
        job.setReducerClass(SumReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(CountSum.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}