package itmo.ddia;

import itmo.ddia.generator.EventGenerator;
import itmo.ddia.mapreduce.EventDriver;
import org.apache.hadoop.fs.Path;

import java.util.UUID;

public final class Main {

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("generate")) {
            EventGenerator.generateFile(java.nio.file.Path.of("/generated/events.csv"));
        } else if (args.length == 1) {
            EventDriver.run(args[0], new Path("hdfs://namenode:8020/data/input/events.csv"),
                    new Path("hdfs://namenode:8020/data/output/" + UUID.randomUUID()));
        } else if (args.length == 3) {
            EventDriver.run(args[0], new Path(args[1]), new Path(args[2]));
        } else {
            throw new IllegalArgumentException("Expected generate or plain|combined|compare [input output]");
        }
    }
}
