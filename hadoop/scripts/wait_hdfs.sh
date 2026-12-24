#!/usr/bin/env bash
set -euo pipefail
EXPECTED="${1:-3}"
ATTEMPTS="${2:-90}"

for ((i=1; i<=ATTEMPTS; i++)); do
    if hdfs dfs -ls / >/dev/null 2>&1; then
        live=$(hdfs dfsadmin -report 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)):.*/\1/p' | head -1)
        safe=$(hdfs dfsadmin -safemode get 2>/dev/null || true)
        if [ "${live:-0}" -ge "$EXPECTED" ] && [[ "$safe" == *OFF* ]]; then
            echo "[wait_hdfs] NameNode ready, live datanodes = $live, safemode = OFF"
            exit 0
        fi
    fi
    sleep 2
done
echo "[wait_hdfs] Timed out waiting for $EXPECTED datanodes" >&2
hdfs dfsadmin -report >&2 || true
exit 1
