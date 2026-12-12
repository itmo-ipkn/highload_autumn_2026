#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

node() { docker compose exec -T namenode "$@"; }
fsck() { node hdfs fsck /input/events.csv -files -blocks -locations; }

summary() {
    fsck | grep -Ei 'Status:|Total blocks \(validated\)|Average block replication:|Under-replicated blocks:|Missing blocks:|Number of data-nodes:'
}

wait_for_nodes() {
    local expected=$1
    for attempt in {1..30}; do
        if node hdfs dfsadmin -report -live | grep "^Live datanodes ($expected)"; then
            return
        fi
        sleep 2
    done
    echo "Expected $expected live datanodes" >&2
    return 1
}

# The live node count can change before fsck updates the block locations.
wait_for_replication() {
    local expected=$1 result
    for attempt in {1..15}; do
        result=$(summary)
        if grep -Eq "Average block replication:[[:space:]]+${expected}([.]0+)?[[:space:]]*$" <<<"$result"; then
            echo "$result"
            return
        fi
        sleep 2
    done
    echo "Expected $expected replicas per block. Last fsck report:" >&2
    echo "$result" >&2
    return 1
}

case "${1:-}" in
    blocks)
        node hdfs dfsadmin -report -live | grep -E '^Name:|^Hostname:'
        fsck
        ;;
    compare)
        node bash job.sh plain
        node bash job.sh combined
        ;;
    failure)
        wait_for_nodes 3
        node hdfs dfs -test -e /hw3-results/combined/_SUCCESS
        trap 'docker compose start dn3 >&2' EXIT
        docker compose stop dn3
        wait_for_nodes 2
        echo 'With dn3 offline'
        wait_for_replication 2
        echo "CSV bytes read from the surviving replicas:"
        node hdfs dfs -cat /input/events.csv | wc -c
        node bash job.sh degraded
        docker compose start dn3
        trap - EXIT
        wait_for_nodes 3
        echo "After restarting dn3"
        wait_for_replication 3
        ;;
    *) echo 'Usage: bash scripts/hdfs.sh blocks|compare|failure' >&2; exit 2 ;;
esac
