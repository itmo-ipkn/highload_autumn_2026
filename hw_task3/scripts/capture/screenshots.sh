#!/usr/bin/env bash
# Take the README screenshots on the real desktop (GNOME, Wayland): every command is run in a
# fullscreen Ptyxis terminal and the screen is captured with grab.sh.
#   scripts/capture/screenshots.sh [hadoop|dn|clickhouse|redis|all]
# Don't touch the computer while it runs: the terminal window must stay in front.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$HERE/../.." && pwd); IMG=$ROOT/docs/img
shot() { "$HERE/shot.sh" "$IMG/$1" "$ROOT/$2" "$3" "${4:-0}"; }
what=${1:-all}

if [[ $what == hadoop || $what == all ]]; then
  shot hadoop-1-hdfs-fsck.png hadoop 'bash scripts/show-fsck.sh'
  shot hadoop-2-mapreduce-combiner.png hadoop 'docker compose run --rm --no-deps mapreduce bash /opt/jobs/scripts/compare.sh 2>/dev/null'
fi

if [[ $what == dn || $what == hadoop || $what == all ]]; then
  # the DataNode experiment takes ~3.5 min; one screenshot after each stage
  marks=$(mktemp -d)
  cmd="bash scripts/datanode-failure.sh datanode-3"
  inner=$(printf 'clear; printf "\\e[1;34m~/hw3/hadoop\\e[0m \\e[1;32m$\\e[0m %%s\\n" %q; MARK_DIR=%q CLEAR=1 %s; sleep 600' "$cmd" "$marks" "$cmd")
  ptyxis -s --fullscreen -T hw3 -d "$ROOT/hadoop" -- bash -c "$inner" >/dev/null 2>&1 &
  pid=$!
  for n in 1 2 3; do
    until [ -e "$marks/block-$n" ]; do sleep 1; done
    sleep 1
    "$HERE/grab.sh" "$IMG/hadoop-$((n + 2))-datanode-step$n.png"
  done
  sleep 1; kill "$pid" 2>/dev/null || true; rm -r "$marks"
fi

if [[ $what == clickhouse || $what == all ]]; then
  shot ch-1-setup.png clickhouse 'bash scripts/show-setup.sh'
  shot ch-2-q1-by-type-hour.png clickhouse 'bash scripts/query.sh q1_events_by_type_hour.sql | head -9; bash scripts/query.sh q1_pivot_one_day.sql'
  shot ch-3-q2-top-buyers.png clickhouse 'cat queries/q2_top_buyers.sql; bash scripts/query.sh q2_top_buyers.sql'
  shot ch-4-q3-quantiles.png clickhouse 'cat queries/q3_quantiles_by_country.sql; bash scripts/query.sh q3_quantiles_by_country.sql'
fi

if [[ $what == redis || $what == all ]]; then
  shot redis-1-config-aof.png redis 'bash scripts/show-config.sh'
  shot redis-2-load-report.png redis 'docker compose run --rm -e DURATION_SEC=15 loadgen 2>/dev/null'
  shot redis-3-live-under-load.png redis 'bash scripts/live-stat.sh 2>/dev/null'
  shot redis-4-distributed-verify.png redis 'bash scripts/distributed.sh 2>/dev/null'
fi
