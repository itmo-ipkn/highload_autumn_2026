#!/usr/bin/env bash
# Одноразовая загрузка файла событий в HDFS. Повторный запуск ничего не перезаписывает.
set -euo pipefail

FILE=/data/events/events.csv
MANIFEST=/data/events/_manifest.json
SIZE_MB=${EVENTS_SIZE_MB:-250}
BLOCK=$((32 * 1024 * 1024))

hdfs dfsadmin -safemode wait

# Ждём все три DataNode: при записи на два узла блоки сразу будут under-replicated
live=0
for _ in $(seq 60); do
  live=$(hdfs dfsadmin -report -live 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p')
  [ "${live:-0}" -ge 3 ] && break
  sleep 2
done
[ "${live:-0}" -ge 3 ] || { echo "живых DataNode: ${live:-0} из 3" >&2; exit 1; }

if hdfs dfs -test -e "$FILE"; then
  echo "$FILE уже есть, генерация пропущена"
else
  [ "${SIZE_MB%.*}" -ge 200 ] || { echo "EVENTS_SIZE_MB=$SIZE_MB, нужно не меньше 200" >&2; exit 1; }
  hdfs dfs -mkdir -p /data/events
  # поток генератора сразу в HDFS, на диск контейнера ничего не пишется;
  # под временным именем, чтобы оборванная загрузка не выглядела готовым файлом
  python3 /opt/hw3/gen_events.py --size-mb "$SIZE_MB" --seed 42 --manifest /tmp/manifest.json |
    hdfs dfs -put -f - "$FILE.tmp"
  hdfs dfs -put -f /tmp/manifest.json "$MANIFEST"
  hdfs dfs -mv "$FILE.tmp" "$FILE"
fi

read -r block repl bytes < <(hdfs dfs -stat '%o %r %b' "$FILE")
echo "$FILE: $bytes байт, блок $block, репликация $repl"
[ "$block" -eq "$BLOCK" ] || { echo "размер блока $block, ожидался $BLOCK" >&2; exit 1; }
[ "$repl" -eq 3 ] || { echo "репликация $repl, ожидалась 3" >&2; exit 1; }
[ "$bytes" -ge $((200 * 1024 * 1024)) ] || { echo "файл меньше 200 МБ" >&2; exit 1; }
