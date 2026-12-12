#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  namenode)
    if [[ ! -e /data/name/current/VERSION ]]; then
      hdfs namenode -format -nonInteractive
    fi
    exec hdfs namenode ;;
  datanode) exec hdfs datanode ;;
  init|compare|degraded) exec hadoop jar /events.jar Events "$1" ;;
  *) exit 2 ;;
esac
