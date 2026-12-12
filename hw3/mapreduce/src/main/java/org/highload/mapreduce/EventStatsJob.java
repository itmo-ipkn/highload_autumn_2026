package org.highload.mapreduce;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

public class EventStatsJob {

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] paths = new GenericOptionsParser(conf, args)
                .getRemainingArgs();

        if (paths.length != 2) {
            System.err.println("Usage: EventStatsJob <input> <output>");
            System.exit(2);
        }

        Job job = Job.getInstance(conf, "Event statistics");

        job.setJarByClass(EventStatsJob.class);
        job.setMapperClass(EventMapper.class);
        if (conf.getBoolean("events.combiner", true)) {
            job.setCombinerClass(EventReducer.class);
        }
        job.setReducerClass(EventReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(EventStatsWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(EventStatsWritable.class);
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, new Path(paths[0]));
        FileOutputFormat.setOutputPath(job, new Path(paths[1]));

        boolean success = job.waitForCompletion(true);
        if (success) {
            long malformed = job.getCounters()
                    .findCounter(
                            EventMapper.EventCounters.MALFORMED_ROWS
                    )
                    .getValue();

            long valid = job.getCounters()
                    .findCounter(
                            EventMapper.EventCounters.VALID_ROWS
                    )
                    .getValue();

            System.out.println("Valid rows: " + valid);
            System.out.println("Malformed rows: " + malformed);
        }

        System.exit(success ? 0 : 1);
    }

}
