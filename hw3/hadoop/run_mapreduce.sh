#!/usr/bin/env bash
set -euo pipefail

mode=${1:-compare}
case "$mode" in
    compare|with-combiner|without-combiner) ;;
    *)
        printf 'Usage: %s [compare|with-combiner|without-combiner]\n' "$0" >&2
        exit 2
        ;;
esac

workdir=$(mktemp -d)
trap 'rm -rf "$workdir"' EXIT
cd "$workdir"
output="/results/${workdir##*/}"
hdfs dfs -mkdir -p "$output"

run_job() {
    local variant=$1
    local -a combiner=()
    if [[ $variant == with-combiner ]]; then
        combiner=(-combiner "python3 events_mapreduce.py combine")
    fi

    mapred streaming \
        -D mapreduce.framework.name=local \
        -D "mapreduce.job.name=Event totals ($variant)" \
        -D mapreduce.job.reduces=1 \
        -files file:///lab/hadoop/events_mapreduce.py \
        -input /events/events.csv \
        -output "$output/$variant" \
        -mapper "python3 events_mapreduce.py map" \
        -reducer "python3 events_mapreduce.py reduce" \
        "${combiner[@]}" 2>&1 | tee "$workdir/$variant.log"
}

if [[ $mode == compare ]]; then
    run_job without-combiner
    run_job with-combiner
    for variant in without-combiner with-combiner; do
        hdfs dfs -cat "$output/$variant/part-*" > "$workdir/$variant.tsv"
        printf '\n%s\n' "$variant"
        awk -F= '
            /Map output records=/ { map_records = $2 }
            /Reduce input records=/ { reduce_records = $2 }
            /Bad rows=/ { bad_rows = $2 }
            END {
                if (map_records == "" || reduce_records == "") exit 1
                printf "Map output records=%s\n", map_records
                printf "Reduce input records=%s\n", reduce_records
                printf "Bad rows=%d\n", bad_rows
            }
        ' "$workdir/$variant.log"
    done
    diff -u "$workdir/without-combiner.tsv" "$workdir/with-combiner.tsv"
    cat "$workdir/with-combiner.tsv"
else
    run_job "$mode"
    hdfs dfs -cat "$output/$mode/part-*"
fi

printf '\nHDFS output: %s\n' "$output"
