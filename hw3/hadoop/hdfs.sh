#!/bin/bash
set -euo pipefail

case "$1" in
    namenode)
        if [[ ! -f /data/name/current/VERSION ]]; then
            hdfs namenode -format -nonInteractive
        fi
        exec hdfs namenode
        ;;
    *)
        echo "Expected namenode" >&2
        exit 2
        ;;
esac
