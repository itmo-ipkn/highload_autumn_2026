#!/usr/bin/env bash
set -euo pipefail

/opt/hadoop-lab/scripts/wait_hdfs.sh 3

if [ ! -s /data/events.csv ]; then
    echo ">>> Generating >200 MiB CSV with Java GenerateEvents"
    java -cp /opt/hadoop-lab/classes com.example.hadoop.GenerateEvents \
        /data/events.csv 215000000 42
fi

echo ">>> Uploading /data/events.csv -> /input/events.csv"
hdfs dfs -mkdir -p /input /output
hdfs dfs -put -f /data/events.csv /input/events.csv
hdfs fsck /input/events.csv -files -blocks -locations | tee /reports/01-fsck-initial.txt

echo ">>> MapReduce WITH combiner"
/opt/hadoop-lab/scripts/run_mr.sh with-combiner true | tee /reports/02-mr-with-combiner.txt

echo ">>> MapReduce WITHOUT combiner"
/opt/hadoop-lab/scripts/run_mr.sh no-combiner false | tee /reports/03-mr-no-combiner.txt

echo ">>> INIT DONE"
