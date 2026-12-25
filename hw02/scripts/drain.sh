#!/usr/bin/env bash
# Run after pausing producers, or once the fixed-size run has finished.
set -euo pipefail
cd "$(dirname "$0")/.."
for attempt in {1..40}; do
  if state=$(./scripts/status.sh group) &&
     awk '$1=="events-processor" && $2=="events" && $6=="0"{n++} END{exit n!=3}' <<<"$state"; then
    echo "$state"
    exit 0
  fi
  sleep 1
done
echo "$state" >&2
echo 'Timed out waiting for zero lag on all three partitions' >&2
exit 1
