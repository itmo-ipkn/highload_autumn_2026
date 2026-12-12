#!/usr/bin/env bash
# Ждём, пока HDFS будет готов: NameNode отвечает и зарегистрировались все DataNode.
# Без этого upload может положить блоки, которым не хватит копий.
set -euo pipefail

WANT_DATANODES="${WANT_DATANODES:-3}"
TIMEOUT="${TIMEOUT:-300}"
start=$SECONDS

timeout_reached() {
  [ $(( SECONDS - start )) -gt "$TIMEOUT" ]
}

echo "[wait] NameNode..."
until hdfs dfs -ls / >/dev/null 2>&1; do
  if timeout_reached; then
    echo "[wait] NameNode не ответил за ${TIMEOUT}s" >&2
    exit 1
  fi
  sleep 2
done

echo "[wait] живых DataNode: ${WANT_DATANODES}..."
until hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (${WANT_DATANODES})"; do
  if timeout_reached; then
    echo "[wait] не дождались ${WANT_DATANODES} DataNode за ${TIMEOUT}s, сейчас:" >&2
    hdfs dfsadmin -report 2>/dev/null | grep -i "live datanodes" >&2 || true
    exit 1
  fi
  sleep 2
done

echo "[wait] кластер готов"
