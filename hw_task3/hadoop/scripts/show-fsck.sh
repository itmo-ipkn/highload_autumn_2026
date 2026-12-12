#!/usr/bin/env bash
# File in HDFS, live DataNodes and block placement. Run from hadoop/.
# DatanodeInfoWithStorage[172.30.0.1N:9866,DS-...,DISK] is shortened to datanode-N(172.30.0.1N).
set -euo pipefail
nn() { docker compose exec -T namenode "$@"; }
echo "### hdfs dfs -ls -h /data/events"
nn hdfs dfs -ls -h /data/events | sed 's/^/  /'
echo "### hdfs dfsadmin -report -live"
nn hdfs dfsadmin -report -live 2>/dev/null | grep -E '^(Live datanodes|Hostname|DFS Used:)' | paste - - | sed 's/^/  /' | sed 's/^  Live/Live/'
echo "### hdfs fsck /data/events/events.csv -files -blocks -locations"
nn hdfs fsck /data/events/events.csv -files -blocks -locations 2>/dev/null \
  | grep -vE '^(Connecting|FSCK started|$)' \
  | sed -E 's/DatanodeInfoWithStorage\[172\.30\.0\.1([0-9]):9866,DS-[0-9a-f-]+,DISK\]/datanode-\1(172.30.0.1\1)/g; s/BP-[0-9.-]+://' \
  | sed -n '1,/^Erasure Coded/p' | grep -v '^Erasure Coded'
