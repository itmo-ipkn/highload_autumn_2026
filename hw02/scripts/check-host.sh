#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
container=$(docker create fib26-events:local Probe)
trap 'docker rm "$container" >/dev/null; rm -rf "$tmp"' EXIT
docker cp "$container:/app/lib" "$tmp/lib"
java -Dorg.slf4j.simpleLogger.defaultLogLevel=warn -cp "$tmp/lib/*" scripts/Brokers.java
