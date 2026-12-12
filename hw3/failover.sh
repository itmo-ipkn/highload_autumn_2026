#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p .runs
file=/events/events.csv
nn() { docker compose exec -T namenode "$@"; }

wait_for_replicas() {
    local phase=$1 copies=$2 report=".runs/$1.fsck"
    for attempt in {1..45}; do
        nn hdfs fsck "$file" -files -blocks -locations > "$report"
        if grep -Eq "Average block replication:[[:space:]]+$copies\\.0" "$report" &&
           grep -Eq 'Missing blocks:[[:space:]]+0$' "$report" &&
           ! grep 'Live_repl=' "$report" | grep -v "Live_repl=$copies " >/dev/null; then
            echo "[$phase]"
            grep -E '^Status:|^ (Number of data-nodes|Under-replicated blocks|Average block replication|Missing blocks):' "$report"
            return
        fi
        sleep 2
    done
    cat "$report" >&2
    return 1
}

checksum() {
    nn hdfs dfs -get -f "$file" /tmp/events-check.csv >&2
    nn sha256sum /tmp/events-check.csv | cut -d' ' -f1
}

nn hdfs dfs -test -e /results/combined/_SUCCESS
wait_for_replicas before 3
original=$(checksum)
echo "SHA256 $original"
trap 'docker compose start dn3' EXIT
docker compose stop dn3
wait_for_replicas offline 2
actual=$(checksum)
echo "SHA256 $actual"
[[ "$original" == "$actual" ]]
docker compose run --rm --no-deps hadoop-init degraded | tee .runs/degraded.log |
    grep -E '^degraded |^MATCH:'
docker compose start dn3
trap - EXIT
wait_for_replicas restored 3
