#!/bin/bash
set -euo pipefail
if [ "$1" = namenode ]; then
 mkdir -p /data/name
 if [ ! -f /data/name/current/VERSION ]; then hdfs namenode -format -nonInteractive; fi
else
 mkdir -p /data/data
fi
exec hdfs "$1"
