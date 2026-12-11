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
  *)
    exec "$@"
    ;;
esac
