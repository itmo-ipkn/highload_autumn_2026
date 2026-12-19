#!/bin/sh
# Run inside the NameNode under a single timeout for both RPCs.
set -eu
mode=$(hdfs dfsadmin -safemode get)
if [ "$mode" != 'Safe mode is OFF' ]; then
  echo "HDFS safe mode: expected 'Safe mode is OFF', got '$mode'" >&2
  exit 1
fi
report=$(hdfs dfsadmin -report)
live=$(printf '%s\n' "$report" | grep '^Live datanodes (' || :)
if [ "$live" != 'Live datanodes (3):' ]; then
  echo "HDFS report: expected three live DataNodes, got '${live:-no live count}'" >&2
  exit 1
fi
