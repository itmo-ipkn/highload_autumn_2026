package hw3;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Counts events per type and sums their amount.
 *
 * Input: CSV lines "event_id,user_id,type,produced_at,amount".
 * Output: "type \t count \t amount_sum".
 *
 * Broken lines are skipped and counted in the BadRecords counter group.
 *
 * Usage: hadoop jar eventstats.jar hw3.EventStats [--combiner|--no-combiner] [--reducers N] in out
 */
public class EventStats extends Configured implements Tool {

    /** User-defined counters: why a line was skipped. */
    public enum BadRecords { EMPTY_LINE, BAD_FIELD_COUNT, BAD_USER_ID, UNKNOWN_TYPE, BAD_AMOUNT }

    public enum Records { HEADER, VALID }

    /** (count, amount in cents). Sum is associative and commutative, so it can be a combiner. */
    public static class CountSum implements Writable {
        long count;
        long cents;

        public void set(long count, long cents) {
            this.count = count;
            this.cents = cents;
        }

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

        @Override
        public String toString() {
            String sign = cents < 0 ? "-" : "";
            long abs = Math.abs(cents);
            return count + "\t" + sign + (abs / 100) + "." + String.format("%02d", abs % 100);
        }
    }

    public static class EventMapper extends Mapper<LongWritable, Text, Text, CountSum> {
        private static final Set<String> TYPES =
                new HashSet<>(Arrays.asList("view", "click", "add_to_cart", "purchase", "refund"));
        private final Text outKey = new Text();
        private final CountSum outVal = new CountSum();

        @Override
        protected void map(LongWritable offset, Text value, Context ctx) throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) {
                ctx.getCounter(BadRecords.EMPTY_LINE).increment(1);
                return;
            }
            if (offset.get() == 0 && line.startsWith("event_id,")) {
                ctx.getCounter(Records.HEADER).increment(1);
                return;
            }
            String[] f = line.split(",", -1);
            if (f.length != 5) {
                ctx.getCounter(BadRecords.BAD_FIELD_COUNT).increment(1);
                return;
            }
            try {
                Long.parseLong(f[1]);
            } catch (NumberFormatException e) {
                ctx.getCounter(BadRecords.BAD_USER_ID).increment(1);
                return;
            }
            String type = f[2];
            if (!TYPES.contains(type)) {
                ctx.getCounter(BadRecords.UNKNOWN_TYPE).increment(1);
                return;
            }
            long cents;
            try {
                cents = parseCents(f[4]);
            } catch (NumberFormatException e) {
                ctx.getCounter(BadRecords.BAD_AMOUNT).increment(1);
                return;
            }
            ctx.getCounter(Records.VALID).increment(1);
            outKey.set(type);
            outVal.set(1, cents);
            ctx.write(outKey, outVal);
        }

        /** "123.4" / "123.45" / "123" -> cents, without going through floating point. */
        static long parseCents(String s) {
            if (s.isEmpty()) {
                throw new NumberFormatException("empty amount");
            }
            int dot = s.indexOf('.');
            if (dot < 0) {
                return Math.multiplyExact(Long.parseLong(s), 100L);
            }
            String whole = s.substring(0, dot);
            String frac = s.substring(dot + 1);
            if (frac.isEmpty() || frac.length() > 2 || !frac.chars().allMatch(Character::isDigit)) {
                throw new NumberFormatException("bad fraction: " + s);
            }
            if (frac.length() == 1) {
                frac = frac + "0";
            }
            boolean neg = whole.startsWith("-");
            long w = whole.isEmpty() || whole.equals("-") ? 0 : Long.parseLong(whole);
            long c = Math.addExact(Math.multiplyExact(Math.abs(w), 100L), Long.parseLong(frac));
            return neg ? -c : c;
        }
    }

    /** Used both as combiner and as reducer: input and output types are the same. */
    public static class SumReducer extends Reducer<Text, CountSum, Text, CountSum> {
        private final CountSum result = new CountSum();

        @Override
        protected void reduce(Text key, Iterable<CountSum> values, Context ctx) throws IOException, InterruptedException {
            long count = 0;
            long cents = 0;
            for (CountSum v : values) {
                count += v.count;
                cents += v.cents;
            }
            result.set(count, cents);
            ctx.write(key, result);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        boolean combiner = true;
        int reducers = 1;
        String in = null;
        String out = null;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--combiner": combiner = true; break;
                case "--no-combiner": combiner = false; break;
                case "--reducers": reducers = Integer.parseInt(args[++i]); break;
                default:
                    if (in == null) in = args[i]; else out = args[i];
            }
        }
        if (in == null || out == null) {
            System.err.println("usage: EventStats [--combiner|--no-combiner] [--reducers N] <in> <out>");
            return 2;
        }

        Configuration conf = getConf();
        Path outPath = new Path(out);
        FileSystem fs = outPath.getFileSystem(conf);
        if (fs.exists(outPath)) {
            fs.delete(outPath, true);
        }

        Job job = Job.getInstance(conf, "event-stats " + (combiner ? "WITH combiner" : "WITHOUT combiner"));
        job.setJarByClass(EventStats.class);
        job.setMapperClass(EventMapper.class);
        if (combiner) {
            job.setCombinerClass(SumReducer.class);
        }
        job.setReducerClass(SumReducer.class);
        job.setNumReduceTasks(reducers);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(CountSum.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(CountSum.class);
        FileInputFormat.addInputPath(job, new Path(in));
        FileOutputFormat.setOutputPath(job, outPath);
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new EventStats(), args));
    }
}
