#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p tools
python3 scripts/report.py

docker run --rm --user "$(id -u):$(id -g)" \
  -e npm_config_cache=/tmp/npm-cache \
  -v "$PWD/tools:/work/tools" -w /work/tools \
  mcr.microsoft.com/playwright:v1.56.0-jammy \
  npm install --save-exact playwright@1.56.0

python3 scripts/demo_server.py > artifacts/demo-server.log 2>&1 &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true' EXIT

docker run --rm --network host --ipc=host --user "$(id -u):$(id -g)" \
  -v "$PWD:/work" -w /work \
  mcr.microsoft.com/playwright:v1.56.0-jammy node scripts/capture.cjs --video

echo 'Saved screenshots/*.png and artifacts/demo.webm'
