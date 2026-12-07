#!/usr/bin/env bash
set -euo pipefail

case "$1" in
  namenode)
    if [[ ! -f /var/lib/hadoop/namenode/current/VERSION ]]; then
      hdfs namenode -format -nonInteractive
    fi
    exec hdfs namenode
    ;;
  datanode)
    exec hdfs datanode
    ;;
  init)
    if ! timeout 300 bash -c '
      until hdfs dfsadmin -report -live 2>/dev/null | grep -q "Live datanodes (3):"; do
        sleep 3
      done
      hdfs dfsadmin -safemode wait && hdfs dfs -mkdir -p /events /results
    '; then
      echo 'HDFS initialization failed. Check the NameNode and DataNode logs.' >&2
      exit 1
    fi
    echo 'HDFS is ready: three live DataNodes and /events, /results available.'
    ;;
  *)
    exec "$@"
    ;;
esac
