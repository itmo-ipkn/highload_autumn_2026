#!/usr/bin/env bash
set -euo pipefail
work=$(mktemp -d)
for mode in false true; do
    hadoop jar /opt/lab/events.jar Events file:///tests/events.csv "file://$work/$mode" "$mode" > "$work/$mode.log" 2>&1
    grep $'METRIC\tMalformedRows\t7' "$work/$mode.log"
    grep $'METRIC\tMAP_OUTPUT_RECORDS\t4' "$work/$mode.log"
done
printf 'purchase\t2\t1100\nrefund\t1\t-250\nview\t1\t0\n' > "$work/expected.tsv"
diff -u "$work/expected.tsv" "$work/false/part-r-00000"
diff -u "$work/expected.tsv" "$work/true/part-r-00000"
echo 'PASS: malformed fields, IDs, dates, types, non-finite amounts, precision, overflow, negative amounts, combiner parity'
