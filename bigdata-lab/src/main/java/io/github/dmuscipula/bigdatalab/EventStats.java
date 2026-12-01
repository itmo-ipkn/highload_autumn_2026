package io.github.dmuscipula.bigdatalab;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Arrays;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class EventStats extends Configured implements Tool {
    public enum EventCounters {
        BAD_ROWS
    }

    public static class EventMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text eventType = new Text();
        private final Text stats = new Text();

        @Override
        protected void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            String[] fields = line.toString().split(",", -1);
            if (fields.length != 5 || Arrays.stream(fields).anyMatch(String::isBlank)) {
                context.getCounter(EventCounters.BAD_ROWS).increment(1);
                return;
            }

            BigDecimal amount;
            try {
                amount = new BigDecimal(fields[4]);
            } catch (NumberFormatException exception) {
                context.getCounter(EventCounters.BAD_ROWS).increment(1);
                return;
            }

            eventType.set(fields[2]);
            stats.set("1\t" + amount.toPlainString());
            context.write(eventType, stats);
        }
    }

    public static class EventReducer extends Reducer<Text, Text, Text, Text> {
        private final Text result = new Text();

        @Override
        protected void reduce(Text eventType, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            long count = 0;
            BigDecimal totalAmount = BigDecimal.ZERO;
            for (Text value : values) {
                String[] stats = value.toString().split("\t", 2);
                count += Long.parseLong(stats[0]);
                totalAmount = totalAmount.add(new BigDecimal(stats[1]));
            }

            result.set(count + "\t" + totalAmount.toPlainString());
            context.write(eventType, result);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: EventStats <input> <output>");
            return 2;
        }

        Job job = Job.getInstance(getConf(), "event stats");
        job.setJarByClass(EventStats.class);
        job.setMapperClass(EventMapper.class);
        job.setCombinerClass(EventReducer.class);
        job.setReducerClass(EventReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new EventStats(), args));
    }
}
