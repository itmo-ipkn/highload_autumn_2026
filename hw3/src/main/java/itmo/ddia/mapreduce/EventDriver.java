package itmo.ddia.mapreduce;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;
import java.util.Arrays;

public final class EventDriver {

    private EventDriver() {
    }

    private static byte[] runJob(Path input, Path output, boolean combine) throws Exception {
        Configuration config = new Configuration();
        config.set("mapreduce.framework.name", "local");
        config.setInt("mapreduce.task.io.sort.mb", 64);

        Job job = Job.getInstance(config, "events-" + (combine ? "combined" : "plain"));
        job.setJarByClass(EventDriver.class);
        job.setMapperClass(EventMapper.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(EventWritable.class);
        if (combine) {
            job.setCombinerClass(EventCombiner.class);
        }
        job.setReducerClass(EventReducer.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, input);
        FileInputFormat.setMaxInputSplitSize(job, 32L * 1024 * 1024);

        FileOutputFormat.setOutputPath(job, output);

        if (!job.waitForCompletion(true)) {
            throw new IOException("Job failed: " + job.getJobName());
        }

        Counters counters = job.getCounters();

        System.out.printf("Combiner=%-5s | Map output records=%d | Reduce input records=%d | BAD_RECORDS=%d%n",
                combine,
                counters.findCounter(TaskCounter.MAP_OUTPUT_RECORDS).getValue(),
                counters.findCounter(TaskCounter.REDUCE_INPUT_RECORDS).getValue(),
                counters.findCounter(EventCounter.BAD_RECORDS).getValue());

        Path result = new Path(output, "part-r-00000");
        try (var stream = result.getFileSystem(config).open(result)) {
            return stream.readAllBytes();
        }
    }

    public static void run(String mode, Path input, Path output) throws Exception {
        byte[] result = switch (mode) {
            case "plain" -> runJob(input, output, false);
            case "combined" -> runJob(input, output, true);
            case "compare" -> {
                byte[] plain = runJob(input, new Path(output, "plain"), false);
                byte[] combined = runJob(input, new Path(output, "combined"), true);

                if (!Arrays.equals(plain, combined)) {
                    throw new IllegalStateException("Results differ");
                }

                System.out.println("Results identical");

                yield combined;
            }
            default -> throw new IllegalArgumentException("Use plain, combined or compare");
        };

        System.out.println("Output: " + output);
        System.out.println("type\tcount\tamount");
        System.out.write(result);
        System.out.flush();
    }
}
