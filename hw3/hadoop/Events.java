import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.DatanodeReportType;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Events {
    static final String[] TYPES = {"view", "click", "add_to_cart", "purchase", "refund"};
    static final int ROWS = 6_200_000;
    static final int BAD_EVERY = 10_000;
    static final Path INPUT = new Path("/events/events.csv");
    enum Quality { BAD_ROWS }

    // Both mapper and combiner emit (count, amount in cents).
    public static class Totals implements Writable {
        long count, cents;

        public void write(DataOutput out) throws IOException {
            out.writeLong(count);
            out.writeLong(cents);
        }

        public void readFields(DataInput in) throws IOException {
            count = in.readLong();
            cents = in.readLong();
        }

        public String toString() {
            return count + "\t" + cents;
        }
    }

    public static class Parse extends Mapper<LongWritable, Text, Text, Totals> {
        final Totals one = new Totals();
        final Text key = new Text();

        protected void map(LongWritable offset, Text row, Context ctx)
                throws IOException, InterruptedException {
            String[] f = row.toString().split(",", -1);
            try {
                if (f.length != 5) throw new IllegalArgumentException();
                one.cents = Long.parseLong(f[4]);
                if (Long.parseLong(f[0]) <= 0 || Long.parseLong(f[1]) <= 0
                        || !Arrays.asList(TYPES).contains(f[2])
                        || Long.parseLong(f[3]) <= 0 || one.cents < 0) {
                    throw new IllegalArgumentException();
                }
            } catch (IllegalArgumentException ex) {
                ctx.getCounter(Quality.BAD_ROWS).increment(1);
                return;
            }
            key.set(f[2]);
            one.count = 1;
            ctx.write(key, one);
        }
    }

    public static class Sum extends Reducer<Text, Totals, Text, Totals> {
        protected void reduce(Text key, Iterable<Totals> values, Context ctx)
                throws IOException, InterruptedException {
            Totals total = new Totals();
            for (Totals v : values) {
                total.count += v.count;
                total.cents += v.cents;
            }
            ctx.write(key, total);
        }
    }

    static void generate(FileSystem fs) throws IOException {
        if (fs.exists(INPUT)) return;
        fs.mkdirs(INPUT.getParent());
        Path temp = new Path("/events/generating");
        Random rng = new Random(42);
        try (BufferedWriter out = new BufferedWriter(
                new OutputStreamWriter(fs.create(temp, true), StandardCharsets.UTF_8))) {
            for (int i = 1; i <= ROWS; i++) {
                if (i % BAD_EVERY == 0) {
                    out.write(i % (2 * BAD_EVERY) == 0 ? "broken\n" : i + ",42,view,1770000000,NaN\n");
                    continue;
                }
                int type = rng.nextInt(TYPES.length);
                int user = 1 + rng.nextInt(100000);
                int amount = type < 2 ? 0 : 1 + rng.nextInt(1000000);
                out.write(i + "," + user + "," + TYPES[type] + "," + (1767225600L + i) + "," + amount + "\n");
            }
        }
        if (!fs.rename(temp, INPUT)) throw new IOException("Cannot publish CSV");
    }

    static long counter(Job job, TaskCounter id) throws IOException {
        return job.getCounters().findCounter(id).getValue();
    }

    static byte[] aggregate(FileSystem fs, String name, boolean combine) throws Exception {
        Path output = new Path("/results/" + name);
        fs.delete(output, true);
        Job job = Job.getInstance(fs.getConf(), name);
        job.setJarByClass(Events.class);
        FileInputFormat.addInputPath(job, INPUT);
        FileOutputFormat.setOutputPath(job, output);
        job.setMapperClass(Parse.class);
        if (combine) job.setCombinerClass(Sum.class);
        job.setReducerClass(Sum.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Totals.class);
        if (!job.waitForCompletion(true)) throw new IOException("Job failed: " + name);

        long bad = job.getCounters().findCounter(Quality.BAD_ROWS).getValue();
        long mapped = counter(job, TaskCounter.MAP_OUTPUT_RECORDS);
        long reduced = counter(job, TaskCounter.REDUCE_INPUT_RECORDS);
        int blocks = fs.getFileBlockLocations(INPUT, 0, fs.getFileStatus(INPUT).getLen()).length;
        System.out.printf("%s | blocks=%d | Map output records=%d | Reduce input records=%d | BAD_ROWS=%d%n",
                name, blocks, mapped, reduced, bad);
        if (bad != ROWS / BAD_EVERY || mapped + bad != ROWS || (combine ? reduced >= mapped : reduced != mapped))
            throw new IOException("Unexpected counters");
        try (InputStream in = fs.open(new Path(output, "part-r-00000"))) {
            return in.readAllBytes();
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.setInt("mapreduce.task.io.sort.mb", 64);
        boolean degraded = args[0].equals("degraded");
        try (DistributedFileSystem fs = (DistributedFileSystem) FileSystem.get(conf)) {
            int required = degraded ? 2 : 3;
            for (int i = 0; fs.getDataNodeStats(DatanodeReportType.LIVE).length != required || fs.isInSafeMode(); i++) {
                if (i == 120) throw new IOException("HDFS not ready");
                Thread.sleep(1000);
            }
            if (args[0].equals("init")) generate(fs);
            long bytes = fs.getFileStatus(INPUT).getLen();
            System.out.printf("%s | bytes=%d | live=%d%n", INPUT, bytes, required);
            if (bytes < 200L * 1024 * 1024) throw new IOException("CSV too small");
            byte[] baseline;
            if (degraded) {
                try (InputStream in = fs.open(new Path("/results/combined/part-r-00000"))) {
                    baseline = in.readAllBytes();
                }
            } else {
                baseline = aggregate(fs, "plain", false);
            }
            byte[] result = aggregate(fs, degraded ? "degraded" : "combined", true);
            if (!Arrays.equals(baseline, result)) throw new IOException("Results differ");
            System.out.println("type\tcount\tamount_cents");
            System.out.print(new String(result, StandardCharsets.UTF_8));
            System.out.println("MATCH: identical aggregates");
        }
    }
}
