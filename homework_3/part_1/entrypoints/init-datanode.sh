#!/bin/bash

set -eou pipefail

DATANODE_DIR="/opt/hadoop/data/dataNode"

if [ ! -d "${DATANODE_DIR}" ]; then
    echo "DataNode directory does not exist. Creating..."
    mkdir -p "${DATANODE_DIR}"
fi

echo "Starting HDFS DataNode Service..."
exec hdfs datanode
