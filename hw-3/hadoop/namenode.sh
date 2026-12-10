#!/usr/bin/env bash
set -euo pipefail
test -s /opt/hadoop/etc/hadoop/hdfs-site.xml
if [[ ! -f /data/name/current/VERSION ]]; then
    hdfs namenode -format -nonInteractive
fi
exec hdfs namenode
