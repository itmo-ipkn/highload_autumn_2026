#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

docker build -t ddia-hw3-hadoop:3.4.1 hadoop
docker compose up -d --no-build
docker compose wait hdfs-init
docker compose up -d --no-deps --wait --wait-timeout 240 clickhouse redis
docker compose ps -a
