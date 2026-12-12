#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
    plain) options=() ;;
    combined|degraded) options=(-combiner "python3 /work/aggregate.py") ;;
    *) echo "Use plain, combined or degraded" >&2; exit 2 ;;
esac
out="/hw3-results/$1"
log=$(mktemp)
trap 'rm -f "$log"' EXIT

# Every run replaces only its own output directory.
cd /tmp
hdfs dfs -rm -r -f -skipTrash "$out" >/dev/null
if ! HADOOP_ROOT_LOGGER=INFO,console mapred streaming \
        -D mapreduce.job.name="events-$1" \
        -D mapreduce.job.reduces=1 \
        -input /input/events.csv \
        -output "$out" \
        -mapper "python3 /work/mapper.py" \
        "${options[@]}" \
        -reducer "python3 /work/aggregate.py" > "$log" 2>&1; then
    tail -60 "$log" >&2
    exit 1
fi

echo "Job: $1"
for name in 'Map output records' 'Combine input records' 'Combine output records' 'Reduce input records' BadRows; do
    grep -F "$name=" "$log" | tail -1 | sed 's/^[[:space:]]*//'
done
hdfs dfs -cat "$out/part-*" | LC_ALL=C awk -F '\t' '
    BEGIN { printf "%-16s %10s %18s\n", "type", "events", "amount" }
    { printf "%-16s %10d %18.2f\n", $1, $2, $3 / 100 }
'
