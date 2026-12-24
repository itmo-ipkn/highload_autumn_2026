package com.example.hadoop;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.TreeMap;

/**
 * MapReduce job: counts events per type and sums their amount (in cents).
 * Broken lines are skipped and accounted for in the custom counter
 *   EventStats.MalformedRecords
 *
 * Usage:
 *   hadoop jar /opt/hadoop-lab/hadoop-lab.jar com.example.hadoop.EventStats \
 *       -D eventstats.combiner=true|false /input/events.csv /output/<name>
 */
public final class EventStats extends Configured implements Tool {

    public static final String GROUP = "EventStats";
    public static final String MALFORMED = "MalformedRecords";
    public static final String VALID = "ValidRecords";
    private static final Set<String> ALLOWED_TYPES = new HashSet<>(
            Arrays.asList("view", "click", "add_to_cart", "purchase", "refund"));

    /** Mutable partial aggregate: (number of events, sum of amount in cents). */
    public static class StatsWritable implements Writable {
        private long count;
        private long amountCents;

        public StatsWritable() { }

        public StatsWritable(long count, long amountCents) {
            this.count = count;
            this.amountCents = amountCents;
        }

        public long getCount() { return count; }
        public long getAmountCents() { return amountCents; }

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

        @Override
        public String toString() {
            return "count=" + count + ", amount=" + formatCents(amountCents);
        }
    }

    public static class EventMapper extends Mapper<LongWritable, Text, Text, StatsWritable> {
        private final Text outKey = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString();
            String[] f = line.split(",", -1);
            if (f.length != 5 || !isLong(f[0]) || !isLong(f[1])
                    || !ALLOWED_TYPES.contains(f[2]) || !isTimestamp(f[3])) {
                context.getCounter(GROUP, MALFORMED).increment(1);
                return;
            }
            long cents;
            try {
                BigDecimal amount = new BigDecimal(f[4]);
                if (amount.signum() < 0 || amount.scale() > 2) {
                    context.getCounter(GROUP, MALFORMED).increment(1);
                    return;
                }
                cents = amount.movePointRight(2).longValueExact();
            } catch (NumberFormatException | ArithmeticException e) {
                context.getCounter(GROUP, MALFORMED).increment(1);
                return;
            }
            outKey.set(f[2]);
            context.write(outKey, new StatsWritable(1L, cents));
            context.getCounter(GROUP, VALID).increment(1);
        }

        private static boolean isLong(String s) {
            if (s.isEmpty()) return false;
            for (int i = 0; i < s.length(); i++) {
                if (s.charAt(i) < '0' || s.charAt(i) > '9') return false;
            }
            return true;
        }

        private static boolean isTimestamp(String s) {
            if (s.length() != 19) return false;
            // 2026-07-01T12:34:56
            return s.charAt(4) == '-' && s.charAt(7) == '-' && s.charAt(10) == 'T'
                    && s.charAt(13) == ':' && s.charAt(16) == ':'
                    && isLong(s.substring(0, 4)) && isLong(s.substring(5, 7))
                    && isLong(s.substring(8, 10)) && isLong(s.substring(11, 13))
                    && isLong(s.substring(14, 16)) && isLong(s.substring(17, 19));
        }
    }

    /** Combiner: keeps map-output types (Text -> StatsWritable), pre-aggregates per split. */
    public static class StatsCombiner extends Reducer<Text, StatsWritable, Text, StatsWritable> {
        @Override
        protected void reduce(Text key, Iterable<StatsWritable> values, Context context)
                throws IOException, InterruptedException {
            long count = 0;
            long cents = 0;
            for (StatsWritable v : values) {
                count += v.getCount();
                cents += v.getAmountCents();
            }
            context.write(key, new StatsWritable(count, cents));
        }
    }

    /** Reducer: final aggregate per event type, formatted for output. */
    public static class StatsReducer extends Reducer<Text, StatsWritable, Text, Text> {
        @Override
        protected void reduce(Text key, Iterable<StatsWritable> values, Context context)
                throws IOException, InterruptedException {
            long count = 0;
            long cents = 0;
            for (StatsWritable v : values) {
                count += v.getCount();
                cents += v.getAmountCents();
            }
            context.write(key, new Text("count=" + count + ", amount=" + formatCents(cents)));
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: EventStats [-D eventstats.combiner=true|false] <input> <output>");
            return 2;
        }
        Configuration conf = getConf();
        boolean useCombiner = conf.getBoolean("eventstats.combiner", true);

        Path input = new Path(args[0]);
        Path output = new Path(args[1]);
        output.getFileSystem(conf).delete(output, true);

        Job job = Job.getInstance(conf, "EventStats(combiner=" + useCombiner + ")");
        job.setJarByClass(EventStats.class);
        job.setMapperClass(EventMapper.class);
        job.setReducerClass(StatsReducer.class);
        if (useCombiner) {
            job.setCombinerClass(StatsCombiner.class);
        }
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(StatsWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        boolean ok = job.waitForCompletion(true);
        printCounters(job, useCombiner);
        return ok ? 0 : 1;
    }

    private static void printCounters(Job job, boolean combiner) throws IOException {
        Counters cs = job.getCounters();
        CounterGroup task = cs.getGroup(TaskCounter.class.getName());
        Counter mapOut = task.findCounter("MAP_OUTPUT_RECORDS");
        Counter combOut = task.findCounter("COMBINE_OUTPUT_RECORDS");
        Counter reduceIn = task.findCounter("REDUCE_INPUT_RECORDS");
        Counter reduceOut = task.findCounter("REDUCE_OUTPUT_RECORDS");

        System.out.println();
        System.out.println("================================================================");
        System.out.println("  Job: " + job.getJobName() + "   |   Combiner: " + (combiner ? "ENABLED" : "DISABLED"));
        System.out.println("----------------------------------------------------------------");
        System.out.println("  EventStats.ValidRecords      = " + cs.findCounter(GROUP, VALID).getValue());
        System.out.println("  EventStats.MalformedRecords  = " + cs.findCounter(GROUP, MALFORMED).getValue());
        System.out.println("  Map output records           = " + mapOut.getValue());
        System.out.println("  Combine output records       = " + combOut.getValue());
        System.out.println("  Reduce input records         = " + reduceIn.getValue());
        System.out.println("  Reduce output records        = " + reduceOut.getValue());
        System.out.println("----------------------------------------------------------------");
        System.out.println("  All TaskCounter groups:");
        TreeMap<String, String> sorted = new TreeMap<>();
        for (Counter c : task) {
            sorted.put(c.getName(), String.valueOf(c.getValue()));
        }
        for (String name : sorted.keySet()) {
            System.out.printf("    %-36s %s%n", name, sorted.get(name));
        }
        System.out.println("================================================================");
    }

    private static String formatCents(long cents) {
        return (cents / 100) + "." + String.format("%02d", cents % 100);
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new EventStats(), args));
    }
}
