#!/usr/bin/env bash
# Run only against the HW3 Compose project. The failure experiment stops dn3.
set -euo pipefail
cd "$(dirname "$0")/.."
dest="${1:-$(mktemp -d)}"
echo "Outputs: $dest"
mkdir -p "$dest"

capture() {
    local file=$1
    shift
    echo "+ $*"
    "$@" | tee "$dest/$file.txt"
}

docker compose config -q
capture blocks bash scripts/hdfs.sh blocks
capture compare bash scripts/hdfs.sh compare
capture failure bash scripts/hdfs.sh failure
capture stats bash clickhouse/query.sh stats
capture hourly bash clickhouse/query.sh hourly 15
capture purchases bash clickhouse/query.sh purchases
capture countries bash clickhouse/query.sh countries

docker compose exec -T clickhouse clickhouse-client --multiquery --query "
    SHOW GRANTS FOR analyst_ro;
    SHOW CREATE SETTINGS PROFILE analyst_profile;
    SHOW CREATE QUOTA analyst_quota;"
docker compose exec -T redis redis-cli CONFIG GET appendonly appendfsync maxmemory maxmemory-policy
for mode in many hot reset; do
    capture "$mode" docker compose run --rm -T redis-load "$mode"
done

QUERY_FORMAT=TSV bash clickhouse/query.sh stats > "$dest/stats.tsv"
QUERY_FORMAT=TSV bash clickhouse/query.sh hourly > "$dest/hourly.tsv"
QUERY_FORMAT=TSV bash clickhouse/query.sh purchases > "$dest/purchases.tsv"
QUERY_FORMAT=TSV bash clickhouse/query.sh countries > "$dest/countries.tsv"
python3 scripts/verify.py "$dest"
