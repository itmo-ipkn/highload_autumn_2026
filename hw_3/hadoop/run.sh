#!/bin/bash
set -euo pipefail
mode=${1:-with}
case "$mode" in
    with|without|failure) ;;
    *) echo "Usage: $0 {with|without|failure}" >&2; exit 2 ;;
esac
jar=$(find /opt/hadoop/share/hadoop/tools/lib -name 'hadoop-streaming-*.jar' -print -quit)
if [ -z "$jar" ]; then echo 'Hadoop Streaming JAR not found' >&2; exit 1; fi
hdfs dfs -rm -r -f "/results/$mode" >&2
args=(
    -D mapreduce.job.reduces=1
    -files /lab/mapper.py,/lab/reducer.py
    -input /events/events.csv
    -output "/results/$mode"
    -mapper 'python3 mapper.py'
    -reducer 'python3 reducer.py'
)
if [ "$mode" != without ]; then
    args+=(-combiner 'python3 reducer.py')
fi
echo "MapReduce mode: $mode"
hadoop jar "$jar" "${args[@]}" 2>&1 | tee "/tmp/$mode.log"
hdfs dfs -cat "/results/$mode/part-*" | python3 -c '
import sys
from decimal import Decimal
print("type | count | amount")
for line in sys.stdin:
    k,n,s = line.strip().replace("\t", ",").split(",")
    print(k,n,format(Decimal(s)/100,".2f"),sep=" | ")
'
