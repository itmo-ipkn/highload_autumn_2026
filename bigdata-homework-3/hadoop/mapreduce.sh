#!/bin/bash
set -euo pipefail

mode=${1:-compare}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
hadoop_bin=$(readlink -f "$(command -v hadoop)")
hadoop_home=${HADOOP_HOME:-$(dirname "$(dirname "$hadoop_bin")")}
streaming=$(find "$hadoop_home/share/hadoop/tools/lib" -name 'hadoop-streaming-*.jar' -print -quit)
[[ -n $streaming ]]

run() {
    local variant=$1
    local target="/netinventory/output/$variant-$(date +%s%N)"
    local options=()
    if [[ $variant == with-combiner ]]; then
        options=(-combiner 'python3 reducer.py')
    fi
    if ! hadoop jar "$streaming" \
        -D mapreduce.framework.name=local \
        -D mapreduce.job.reduces=1 \
        -D mapreduce.task.io.sort.mb=32 \
        -files /lab/hadoop/mapper.py,/lab/hadoop/reducer.py \
        -input /netinventory/input/events.csv \
        -output "$target" \
        -mapper 'python3 mapper.py' \
        -reducer 'python3 reducer.py' "${options[@]}" >"$work/$variant.log" 2>&1; then
        cat "$work/$variant.log" >&2
        return 1
    fi
    echo "=== $variant ==="
    awk -F= '
        {
            sub(/^[[:space:]]+/, "", $1)
            counters[$1] = $2
        }
        END {
            n = split("Map output records|Combine input records|Combine output records|Reduce input records|Invalid rows|Invalid amount|Invalid timestamp|Invalid user ID|Missing asset tag", keys, "|")
            for (i = 1; i <= n; i++)
                if (keys[i] in counters)
                    print keys[i] "=" counters[keys[i]]
        }
    ' "$work/$variant.log"
    hdfs dfs -cat "$target/part-*" >"$work/$variant.tsv"
    printf 'event_type\tcount\tamount_kopecks\n'
    cat "$work/$variant.tsv"
}

case "$mode" in
    plain|with-combiner) run "$mode" ;;
    compare)
        run plain
        run with-combiner
        cmp "$work/plain.tsv" "$work/with-combiner.tsv"
        echo "Totals match."
        ;;
    *) echo "Usage: hadoop-job [compare|plain|with-combiner]" >&2; exit 2 ;;
esac
