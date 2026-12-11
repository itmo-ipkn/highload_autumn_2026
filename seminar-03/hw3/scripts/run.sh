#!/usr/bin/env bash
# One entry point for the whole homework: everything is started by docker compose,
# then the three demo scripts produce the raw transcripts that render_screenshots.py
# turns into the PNGs embedded in the README.
#
# Run: bash scripts/run.sh
set -uo pipefail
cd "$(dirname "$0")/.."

# Arguments that look like Unix paths (HDFS paths, mount paths) must reach the
# containers unchanged; the MSYS argument converter rewrites them on Git Bash.
export MSYS_NO_PATHCONV=1

# --wait blocks until every service with a healthcheck is healthy. hadoop-init loads
# the events file into HDFS, redis-load runs the load test; both are one-shot services.
docker compose up -d --wait

bash scripts/part1.sh > screenshots/raw/part1.txt 2>&1
bash scripts/part2.sh > screenshots/raw/part2.txt 2>&1
bash scripts/part3.sh > screenshots/raw/part3.txt 2>&1

python scripts/render_screenshots.py
