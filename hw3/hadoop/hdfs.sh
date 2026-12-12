#!/bin/bash
set -euo pipefail

case "$1" in
    namenode)
        if [[ ! -f /data/name/current/VERSION ]]; then
            hdfs namenode -format -nonInteractive
        fi
        exec hdfs namenode
        ;;
    datanode)
        exec hdfs datanode
        ;;
    init)
        for ((attempt = 1; attempt <= 60; attempt++)); do
            if hdfs dfsadmin -report -live 2>/dev/null | grep '^Live datanodes (3):' >/dev/null; then
                break
            fi
            if [[ $attempt == 60 ]]; then
                echo "Three DataNodes did not register" >&2
                exit 1
            fi
            sleep 2
        done
        timeout 120 hdfs dfsadmin -safemode wait
        hdfs dfs -mkdir -p /input
        if ! hdfs dfs -test -e /input/events.csv; then
            file=$(mktemp)
            trap 'rm -f "$file"' EXIT
            awk -f /lab/generate.awk >"$file"
            test "$(wc -c <"$file")" -ge 209715200
            hdfs dfs -put -f "$file" /input/events.csv.upload
            hdfs dfs -mv /input/events.csv.upload /input/events.csv
        fi
        hdfs dfs -stat '%b bytes, block size %o, replication %r' /input/events.csv
        ;;
    *)
        echo "Expected namenode, datanode or init" >&2
        exit 2
        ;;
esac
