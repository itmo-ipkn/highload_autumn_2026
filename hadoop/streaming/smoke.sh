#!/usr/bin/env bash
set -euo pipefail

work_dir=$(mktemp -d)
trap 'rm -rf -- "$work_dir"' EXIT
cd "$work_dir"

if ! mapred streaming \
    -D fs.defaultFS=file:/// \
    -D mapreduce.framework.name=local \
    -D mapreduce.job.reduces=0 \
    -files /usr/local/bin/events-mapper \
    -input file:///usr/local/share/ddia-hw3/sample.txt \
    -output "file://$work_dir/output" \
    -mapper ./events-mapper > job.log 2>&1; then
    cat job.log >&2
    exit 1
fi

printf 'purchase\t1\t1234\nview\t1\t0\npurchase\t1\t250\nrefund\t1\t-75\n' > expected.tsv
diff -u expected.tsv output/part-00000

if ! awk '
    /^[[:space:]]*Events$/ { in_group = 1; next }
    in_group && /^[[:space:]]*BadRows=1$/ { found = 1; print; exit }
    in_group { in_group = 0 }
    END { exit !found }
' job.log; then
    cat job.log >&2
    exit 1
fi

cat output/part-00000
