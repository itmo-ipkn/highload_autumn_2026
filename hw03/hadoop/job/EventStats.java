import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class EventStats {
    enum Quality { BAD_ROWS }

    // One binary format for map output, partial aggregates and final totals.
    public static class Stats implements Writable {
        private long count;
        private long cents;

        public Stats() {}
        Stats(long count, long cents) {
            this.count = count;
            this.cents = cents;
        }

        void add(Stats other) {
            count = Math.addExact(count, other.count);
            cents = Math.addExact(cents, other.cents);
        }

        @Override public void write(DataOutput out) throws IOException {
            out.writeLong(count);
            out.writeLong(cents);
        }

        @Override public void readFields(DataInput in) throws IOException {
            count = in.readLong();
            cents = in.readLong();
        }

        @Override public String toString() {
            return count + "\t" + BigDecimal.valueOf(cents, 2).toPlainString();
        }
    }

    public static class ReadEvent extends Mapper<LongWritable, Text, Text, Stats> {
        private static final Set<String> TYPES = Set.of("view","click","add_to_cart","purchase","refund");

        @Override
        protected void map(LongWritable offset, Text line, Context ctx)
                throws IOException, InterruptedException {
            String[] fields = line.toString().split(",", -1);
            long cents;
            try {
                if (fields.length != 5 || Long.parseLong(fields[0]) < 1 ||
                        Long.parseLong(fields[1]) < 1 || !TYPES.contains(fields[2])) {
                    ctx.getCounter(Quality.BAD_ROWS).increment(1);
                    return;
                }
                Instant.parse(fields[3]);
                cents = new BigDecimal(fields[4]).movePointRight(2).longValueExact();
            } catch (NumberFormatException | ArithmeticException | DateTimeParseException e) {
                ctx.getCounter(Quality.BAD_ROWS).increment(1);
                return;
            }
            ctx.write(new Text(fields[2]), new Stats(1, cents));
        }
    }

    public static class Totals extends Reducer<Text, Stats, Text, Stats> {
        @Override
        protected void reduce(Text key, Iterable<Stats> values, Context ctx)
                throws IOException, InterruptedException {
            Stats sum = new Stats();
            for (Stats value : values) sum.add(value);
            ctx.write(key, sum);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3 || !(args[0].equals("on") || args[0].equals("off"))) {
            throw new IllegalArgumentException("Expected: on|off input output");
        }
        Job job = Job.getInstance(new Configuration(), "event totals: combiner " + args[0]);
        job.setJarByClass(EventStats.class);
        job.setMapperClass(ReadEvent.class);
        if (args[0].equals("on")) job.setCombinerClass(Totals.class);
        job.setReducerClass(Totals.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Stats.class);
        FileInputFormat.addInputPath(job, new Path(args[1]));
        FileOutputFormat.setOutputPath(job, new Path(args[2]));
        if (!job.waitForCompletion(true)) throw new IOException("Job failed");
        var counters = job.getCounters();
        System.out.println("Combiner: " + args[0]);
        System.out.println("Map output records: " + counters.findCounter(TaskCounter.MAP_OUTPUT_RECORDS).getValue());
        System.out.println("Reduce input records: " + counters.findCounter(TaskCounter.REDUCE_INPUT_RECORDS).getValue());
        System.out.println("Bad rows: " + counters.findCounter(Quality.BAD_ROWS).getValue());
    }
}
