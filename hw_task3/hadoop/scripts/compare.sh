#!/usr/bin/env bash
# Print the job result and shuffle counters of the two runs side by side (logs are kept in HDFS).
set -euo pipefail
get() { hdfs dfs -cat "/out/_logs/$1.log" 2>/dev/null | grep -E "^\s+$2=" | head -1 | sed 's/.*=//'; }

echo "### result: /out/with_combiner/part-r-00000  (type, events, sum(amount))"
hdfs dfs -cat /out/with_combiner/part-r-00000 | awk -F'\t' '{printf "  %-12s %10s %16s\n", $1, $2, $3}'
echo
echo "### skipped lines (user counter group hw3.EventStats\$BadRecords)"
hdfs dfs -cat /out/_logs/with_combiner.log | sed -n '/hw3.EventStats\$BadRecords/,/hw3.EventStats\$Records/p' | grep '=' | sed 's/^\s*/  /'
echo
printf "### %-34s %15s %15s\n" "counter" "WITH combiner" "NO combiner"
for c in "Map input records" "Map output records" "Combine input records" "Combine output records" \
         "Reduce input records" "Reduce input groups" "Reduce output records" \
         "Map output materialized bytes" "Reduce shuffle bytes" "Spilled Records"; do
  printf "    %-34s %15s %15s\n" "$c" "$(get with_combiner "$c")" "$(get no_combiner "$c")"
done
echo
echo "### outputs identical: $(diff <(hdfs dfs -cat /out/with_combiner/part-r-00000) <(hdfs dfs -cat /out/no_combiner/part-r-00000) >/dev/null && echo YES || echo NO)"
