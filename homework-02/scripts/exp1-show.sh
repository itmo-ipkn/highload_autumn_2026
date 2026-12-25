#!/usr/bin/env bash
set -euo pipefail
dir=${1:?usage: $0 runs/<RUN_ID>}
cat "$dir/timeline.txt"
echo
awk '/^---/ { t = $2 } /^p[0-9]/ && $NF != prev[$1] { print t, $0; prev[$1] = $NF }' "$dir/group-after-kill.txt"
echo
sed -E 's/^(consumer-[0-9])-1 *\| time=[0-9-]+T([0-9:.]+)Z level=[A-Z]+ msg=/\1 \2 /' "$dir/consumers.log" |
  sort -k2 | grep -E 'assigned|revoked|first record|rewound|duplicate discarded' |
  sed -E 's/ event_id=[^ ]+//; s/ user_id=[^ ]+//' | cut -c1-150 | awk '/duplicate discarded/ { if (++d > 3) next } { print }'
echo "duplicate discarded lines: $(grep -c 'duplicate discarded' "$dir/consumers.log")"
echo
cat "$dir/sink.txt"
