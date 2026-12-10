import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Events {
    static final Set<String> TYPES = Set.of("view", "click", "add_to_cart", "purchase", "refund");

    static String[] parse(String line) {
        String[] fields = line.split(",", -1);
        if (fields.length != 5 || !TYPES.contains(fields[2])) {
            throw new IllegalArgumentException("Invalid CSV fields");
        }
        if (Long.parseLong(fields[0]) <= 0 || Long.parseLong(fields[1]) <= 0) {
            throw new IllegalArgumentException("IDs must be positive");
        }
        Instant.parse(fields[3]);
        long cents = new BigDecimal(fields[4]).setScale(2, RoundingMode.UNNECESSARY)
            .movePointRight(2).longValueExact();
        return new String[] {fields[2], Long.toString(cents)};
    }

    public static class EventMapper extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        public void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            String[] event;
            try {
                event = parse(line.toString());
            } catch (IllegalArgumentException | ArithmeticException | java.time.DateTimeException e) {
                context.getCounter("Events", "MalformedRows").increment(1);
                return;
            }
            context.write(new Text(event[0]), new Text("1\t" + event[1]));
        }
    }

    public static class SumReducer extends Reducer<Text, Text, Text, Text> {
        @Override
        public void reduce(Text type, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            long count = 0;
            long cents = 0;
            for (Text value : values) {
                String[] pair = value.toString().split("\t");
                count = Math.addExact(count, Long.parseLong(pair[0]));
                cents = Math.addExact(cents, Long.parseLong(pair[1]));
            }
            context.write(type, new Text(count + "\t" + cents));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3 || !(args[2].equals("true") || args[2].equals("false"))) {
            throw new IllegalArgumentException("Events INPUT OUTPUT true|false");
        }
        Job job = Job.getInstance(new Configuration(), "events-combiner-" + args[2]);
        job.setJarByClass(Events.class);
        job.setMapperClass(EventMapper.class);
        job.setReducerClass(SumReducer.class);
        if (Boolean.parseBoolean(args[2])) {
            job.setCombinerClass(SumReducer.class);
        }
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        if (!job.waitForCompletion(true)) {
            System.exit(1);
        }

        for (TaskCounter counter : new TaskCounter[] {
                TaskCounter.MAP_INPUT_RECORDS, TaskCounter.MAP_OUTPUT_RECORDS,
                TaskCounter.COMBINE_INPUT_RECORDS, TaskCounter.COMBINE_OUTPUT_RECORDS,
                TaskCounter.REDUCE_INPUT_RECORDS}) {
            System.out.println("METRIC\t" + counter + "\t" + job.getCounters().findCounter(counter).getValue());
        }
        System.out.println("METRIC\tMalformedRows\t"
            + job.getCounters().findCounter("Events", "MalformedRows").getValue());
    }
}
