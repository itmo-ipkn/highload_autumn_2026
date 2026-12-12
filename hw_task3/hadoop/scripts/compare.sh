#!/usr/bin/env bash
# Print the job result and shuffle counters of the two runs side by side (logs are kept in HDFS).
set -euo pipefail
t=$(mktemp -d)
hdfs dfs -get /out/_logs/with_combiner.log /out/_logs/no_combiner.log "$t/" 2>/dev/null
hdfs dfs -get /out/with_combiner/part-r-00000 "$t/with.txt" 2>/dev/null
hdfs dfs -get /out/no_combiner/part-r-00000 "$t/no.txt" 2>/dev/null
get() { grep -E "^\s+$2=" "$t/$1.log" | head -1 | sed 's/.*=//'; }

echo "### result: /out/with_combiner/part-r-00000  (type, events, sum(amount))"
awk -F'\t' '{printf "  %-12s %10s %16s\n", $1, $2, $3}' "$t/with.txt"
echo
echo "### skipped lines (user counter group hw3.EventStats\$BadRecords)"
sed -n '/hw3.EventStats\$BadRecords/,/hw3.EventStats\$Records/p' "$t/with_combiner.log" | grep '=' | sed 's/^\s*/  /'
echo
printf "### %-34s %15s %15s\n" "counter" "WITH combiner" "NO combiner"
for c in "Map input records" "Map output records" "Combine input records" "Combine output records" \
         "Reduce input records" "Reduce input groups" "Reduce output records" \
         "Map output materialized bytes" "Reduce shuffle bytes" "Spilled Records"; do
  printf "    %-34s %15s %15s\n" "$c" "$(get with_combiner "$c")" "$(get no_combiner "$c")"
done
echo
echo "### outputs identical: $(cmp -s "$t/with.txt" "$t/no.txt" && echo YES || echo NO)"
rm -r "$t"
