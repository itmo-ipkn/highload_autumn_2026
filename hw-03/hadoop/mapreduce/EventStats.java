import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.math.BigDecimal;

import org.apache.hadoop.conf.Configured;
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
 * По CSV event_id,user_id,type,produced_at,amount считает для каждого type
 * число событий и сумму amount. Битые строки пропускаются и считаются в счётчике
 * EventStats$Quality.MALFORMED_LINES.
 *
 * Запуск: hadoop jar eventstats.jar EventStats [-D eventstats.combiner=false] <input> <output>
 */
public class EventStats extends Configured implements Tool {

    /** Пользовательский счётчик: в отчёте задачи виден как группа EventStats$Quality. */
    public enum Quality { MALFORMED_LINES }

    /** Значение для пары (type -> count, sum). Сумма хранится в копейках, чтобы не терять точность на double. */
    public static class CountSum implements Writable {
        private long count;
        private long cents;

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

        /** В таком виде TextOutputFormat пишет значение в результат: count \t sum. */
        @Override
        public String toString() {
            return count + "\t" + BigDecimal.valueOf(cents, 2).toPlainString();
        }
    }

    public static class EventMapper extends Mapper<LongWritable, Text, Text, CountSum> {
        private final Text type = new Text();
        private final CountSum one = new CountSum();

        @Override
        protected void map(LongWritable offset, Text line, Context ctx) throws IOException, InterruptedException {
            String[] f = line.toString().split(",", -1);
            if (f.length != 5 || f[2].isEmpty()) {
                ctx.getCounter(Quality.MALFORMED_LINES).increment(1);
                return;
            }
            long cents;
            try {
                cents = new BigDecimal(f[4].trim()).movePointRight(2).longValueExact();
            } catch (NumberFormatException | ArithmeticException e) {
                ctx.getCounter(Quality.MALFORMED_LINES).increment(1);
                return;
            }
            type.set(f[2]);
            one.set(1, cents);
            ctx.write(type, one);
        }
    }

    /**
     * Складывает count и sum по ключу. Сложение ассоциативно и коммутативно, а тип выхода
     * совпадает с типом входа, поэтому этот же класс используется и как combiner.
     */
    public static class SumReducer extends Reducer<Text, CountSum, Text, CountSum> {
        private final CountSum total = new CountSum();

        @Override
        protected void reduce(Text type, Iterable<CountSum> values, Context ctx) throws IOException, InterruptedException {
            long count = 0;
            long cents = 0;
            for (CountSum v : values) {
                count += v.count;
                cents += v.cents;
            }
            total.set(count, cents);
            ctx.write(type, total);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: EventStats [-D eventstats.combiner=false] <input> <output>");
            return 2;
        }
        boolean combiner = getConf().getBoolean("eventstats.combiner", true);

        Job job = Job.getInstance(getConf(), "event-stats (combiner=" + combiner + ")");
        job.setJarByClass(EventStats.class);
        job.setMapperClass(EventMapper.class);
        if (combiner) {
            job.setCombinerClass(SumReducer.class);
        }
        job.setReducerClass(SumReducer.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(CountSum.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new EventStats(), args));
    }
}
