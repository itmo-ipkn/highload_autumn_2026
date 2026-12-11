#!/bin/bash
set -euo pipefail

if [[ $1 == namenode && ! -f /data/nn/current/VERSION ]]; then
    hdfs namenode -format -nonInteractive
fi
export HADOOP_HEAPSIZE_MAX=384
exec hdfs "$1"
