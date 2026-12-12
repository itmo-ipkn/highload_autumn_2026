#!/usr/bin/env bash
set -euo pipefail

mkdir -p /data/logs /data/tmp
chown -R hadoop:hadoop /data

case "$1" in
  namenode)
    if [ ! -f /data/name/current/VERSION ]; then
      runuser -u hadoop -- hdfs namenode -format -nonInteractive
    fi

    exec runuser -u hadoop -- hdfs namenode
    ;;
  datanode)
    exec runuser -u hadoop -- hdfs datanode
    ;;
  resourcemanager)
    exec runuser -u hadoop -- yarn resourcemanager
    ;;
  nodemanager)
    exec runuser -u hadoop -- yarn nodemanager
    ;;
  init)
    exec runuser -u hadoop -- bash /work/hadoop/init.sh
    ;;
  client)
    exec runuser -u hadoop -- sleep infinity
    ;;
  *)
    echo "Unknown role: $1" >&2
    exit 2
    ;;
esac
