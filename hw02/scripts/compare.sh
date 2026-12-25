#!/usr/bin/env bash
# Stop the main lab before running this comparison (the host ports must be free).
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose build producer1 >&2
export RATE_PER_POD=24 PROCESSING_DELAY_MS=37 EVENTS_PER_POD=400
for mode in user_id none; do
  (
    export KEY_MODE=$mode
    export COMPOSE_PROJECT_NAME="fib26-compare-${mode//_/-}-$(date +%s)-$$"
    echo "Project: $COMPOSE_PROJECT_NAME / KEY_MODE=$KEY_MODE" >&2
    # This project has its own new volumes, unrelated to the main lab.
    trap 'docker compose down --volumes >&2' EXIT
    docker compose up -d >&2
    docker compose wait producer1 producer2 producer3 >&2
    ./scripts/drain.sh >&2
    ./verify
  )
done
