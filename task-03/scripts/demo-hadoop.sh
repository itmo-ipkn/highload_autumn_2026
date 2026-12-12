#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

hdfs_cli() {
  timeout 20s docker compose exec -T --user hadoop client hdfs "$@" < /dev/null
}

printf 'HADOOP: файл в HDFS\n\n'
hdfs_cli dfs -ls -h /events/events.csv

printf '\nБлоки и реплики:\n'
hdfs_cli fsck /events/events.csv -files -blocks |
  sed -n '/Live_repl=/p; /Status:/p; /Under-replicated blocks:/p'

printf '\nАгрегаты выполненной MapReduce-задачи:\n'
mr_output=$(sed -n 's/^RESULT_PATH=//p' artifacts/hadoop-combined.log | tail -n 1)

if [[ ! "$mr_output" =~ ^/results/combined-[0-9]+$ ]]; then
  echo 'Не найден путь сохранённого результата MapReduce' >&2
  exit 1
fi

hdfs_cli dfs -cat "$mr_output/part-00000" |
  awk 'BEGIN {printf "%-14s %10s %16s\n", "type", "count", "amount"}
       {printf "%-14s %10s %16.2f\n", $1, $2, $3/100}'
