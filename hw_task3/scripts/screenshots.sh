#!/usr/bin/env bash
# Regenerate the README screenshots from live output: scripts/screenshots.sh [hadoop|clickhouse|redis|all]
# Needs: running stacks, firefox (headless) for rendering. The DataNode experiment is run separately
# (hadoop/scripts/datanode-failure.sh writes docs/logs/dn-*.txt, rendered here).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
IMG=$ROOT/docs/img
png() { python3 "$ROOT/scripts/term2png.py" "$IMG/$1" "$2" "$3"; }
what=${1:-all}

if [[ $what == hadoop || $what == all ]]; then
  cd "$ROOT/hadoop"
  bash scripts/show-fsck.sh | png hadoop-1-hdfs-fsck.png \
    "bash scripts/show-fsck.sh   # hdfs fsck -files -blocks -locations (datanode IPs shortened)" "hadoop: 220 MiB file, 7 blocks x 3 replicas"
  docker compose run --rm --no-deps -T mapreduce bash /opt/jobs/scripts/compare.sh 2>&1 | grep -v Container | png hadoop-2-mapreduce-combiner.png \
    "docker compose run --rm mapreduce bash /opt/jobs/scripts/compare.sh" "hadoop: MapReduce result and combiner counters"
  SH='s/DatanodeInfoWithStorage\[172\.30\.0\.1([0-9]):9866,DS-[0-9a-f-]+,DISK\]/datanode-\1/g; s/BP-[0-9.-]+://g; s/(Target Replicas is 3 but found 2 live replica\(s\)).*/\1/'
  cat ../docs/logs/dn-{0,1,2}-*.txt | grep -v Container | sed -E "$SH" | png hadoop-3-datanode-down.png \
    "bash scripts/datanode-failure.sh datanode-3   # steps 0-4" "hadoop: one DataNode stopped"
  grep -v Container ../docs/logs/dn-3-restored.txt | sed -E "$SH" | png hadoop-4-datanode-restored.png \
    "bash scripts/datanode-failure.sh datanode-3   # steps 5-6" "hadoop: DataNode is back"
fi

if [[ $what == clickhouse || $what == all ]]; then
  cd "$ROOT/clickhouse"
  bash scripts/show-setup.sh | png ch-1-setup.png "bash scripts/show-setup.sh" "clickhouse: table, partitions, analyst_ro"
  groups=$(docker compose exec -T clickhouse clickhouse-client -u analyst_ro --password analyst_pass_2026 \
    -q "SELECT count() FROM (SELECT event_type, toStartOfHour(event_time) h FROM events GROUP BY event_type, h)")
  { grep -v '^--' queries/q1_events_by_type_hour.sql; echo
    bash scripts/query.sh q1_events_by_type_hour.sql 2>/dev/null | sed -n '1,14p'
    echo "   ... full result: $groups groups (5 types x 91 days x 24 hours)"; echo
    echo "### same aggregation pivoted for one day (q1_pivot_one_day.sql)"
    bash scripts/query.sh q1_pivot_one_day.sql; } | png ch-2-q1-by-type-hour.png \
    "bash scripts/query.sh q1_events_by_type_hour.sql   # as analyst_ro" "clickhouse: events by event_type and hour"
  { grep -v '^-- 5' queries/q2_top_buyers.sql; echo; bash scripts/query.sh q2_top_buyers.sql; } | png ch-3-q2-top-buyers.png \
    "bash scripts/query.sh q2_top_buyers.sql   # as analyst_ro" "clickhouse: top-10 users by purchase amount"
  { grep -v '^-- 5' queries/q3_quantiles_by_country.sql; echo; bash scripts/query.sh q3_quantiles_by_country.sql; } | png ch-4-q3-quantiles.png \
    "bash scripts/query.sh q3_quantiles_by_country.sql   # as analyst_ro" "clickhouse: amount quantiles by country"
fi

if [[ $what == redis || $what == all ]]; then
  cd "$ROOT/redis"
  docker compose run --rm -T loadgen 2>&1 | grep -v Container | png redis-2-load-report.png \
    "docker compose run --rm loadgen   # 45 normal clients + 5 bots, 20 s" "redis: rate limiter under load (INCR + EXPIRE)"
  bash scripts/live-stat.sh 2>&1 | png redis-3-live-under-load.png \
    "bash scripts/live-stat.sh   # watching Redis while loadgen is running" "redis: live view during the load"
  bash scripts/distributed.sh 2>&1 | grep -v Container | png redis-4-distributed-verify.png \
    "bash scripts/distributed.sh   # docker compose up --scale loadgen=3 + verify" "redis: 3 concurrent load generators, one global limit"
  bash scripts/show-config.sh | png redis-1-config-aof.png "bash scripts/show-config.sh" "redis: config, AOF, restart"
fi
