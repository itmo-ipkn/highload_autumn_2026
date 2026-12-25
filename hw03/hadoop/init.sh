#!/usr/bin/env bash
set -euo pipefail
for attempt in {1..60}; do
  if curl -fsS 'http://namenode:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState' |
      grep -Eq '"NumLiveDataNodes" *: *3'; then
    break
  fi
  if [[ "$attempt" = 60 ]]; then echo "Timed out waiting for three DataNodes" >&2; exit 1; fi
  sleep 2
done
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /input /output
file=/input/events.csv
if ! hdfs dfs -test -e "$file"; then
  tmp="/input/.partial-$$-$RANDOM"
  java -Xmx96m -cp /opt/lab Generate | hdfs dfs -put - "$tmp"
  hdfs dfs -mv "$tmp" "$file"
fi
hdfs dfs -stat 'bytes=%b block_bytes=%o replication=%r' "$file"
test "$(hdfs dfs -stat '%b' "$file")" -ge 209715200
test "$(hdfs dfs -stat '%o' "$file")" = "$DFS_BLOCK_BYTES" || {
  echo "Existing file uses another block size. Start a new Compose project for fresh volumes." >&2
  exit 1
}
