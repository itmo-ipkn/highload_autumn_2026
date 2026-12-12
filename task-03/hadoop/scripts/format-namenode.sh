#!/bin/bash
mkdir -p /tmp/hadoop-hadoop/dfs/name
chown -R hadoop:hadoop /tmp/hadoop-hadoop/dfs/name
runuser -u hadoop -- hdfs namenode -format -force
