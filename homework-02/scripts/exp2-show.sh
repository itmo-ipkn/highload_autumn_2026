#!/usr/bin/env bash
set -euo pipefail
dir=${1:?usage: $0 runs/<RUN_ID>}
grep -vE 'snapshot:|takeover' "$dir/timeline.txt"
echo
awk '
  /^=== / { label = $0; sub(/^=== /, "", label); sub(/ \(via kafka-[0-9]\)/, "", label) }
  /Topic: events\tPartition/ {
    elr = $0; sub(/.*\tElr: */, "", elr); sub(/\t.*/, "", elr)
    print label, "| p" $4, "leader=" $6, "isr=" $10, "elr=" (elr == "" ? "-" : elr)
  }
  /^events-processor .*\(/ { print label, "| coordinator", $2 }
' "$dir/snapshots.txt" | grep -vE 'manual|\+30s'
echo
echo "producer-1 progress:"
grep 'producer_id=1 ' "$dir/producers.log" | grep msg=progress |
  sed -E 's/^time=[0-9-]+T([0-9:]+)\.[0-9]+Z .*acked=([0-9]+) failed=([0-9]+) buffered=([0-9]+) rate=([^ ]+)/  \1 acked=\2 failed=\3 buffered=\4 rate=\5/' |
  awk '{ split($5, r, "="); if (NR % 3 == 1 || r[2] != prev) print; prev = r[2] }'
grep 'producer summary' "$dir/producers.log" | sed -E 's/.*(producer_id=[0-9]).*(complete=[a-z]+).*(acked=[0-9]+) (failed=[0-9]+) (uncertain=[0-9]+).*/  \1 \2 \3 \4 \5/'
f="$dir/brokers-full.log"
if [[ -f "$f" ]]; then
  echo
  echo "NotEnoughReplicasException on brokers: $(grep -c 'NotEnoughReplicasException:' "$f") times, by partition:"
  grep -oE 'for partition [a-z.]+-[0-9]+' "$f" | sort | uniq -c | sed 's/^ */  /'
  echo "first and last:"
  grep -B1 'NotEnoughReplicasException:' "$f" | grep -oE '^\[[0-9-]+ [0-9:,]+\]' | sed -n '1p;$p' | sed 's/^/  /'
  grep -m1 -oE 'The size of the current ISR : [0-9]+ is insufficient to satisfy the min.isr requirement of [0-9]+' "$f" | sed 's/^/  /'
  echo "KRaft quorum:"
  grep -E 'Completed transition to (Leader\(|ResignedState|CandidateState)|Did not receive fetch request from the majority' "$f" |
    sed -E 's/^\[[0-9-]+ ([0-9:,]+)\] INFO \[RaftManager id=([0-9])\] /  \1 node\2 /; s/(Completed transition to [A-Za-z]+)\(.*epoch=([0-9]+).*/\1 epoch=\2/; s/ within 3000ms.*/ within 3000ms/' |
    sort | awk '!seen[$0]++'
fi
