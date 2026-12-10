#!/usr/bin/env bash
# Часть 1: fsck файла, задача без combiner и с ним, сравнение счётчиков, проверка по манифесту.
set -euo pipefail
cd "$(dirname "$0")/.."

R=results/part1
mkdir -p "$R"
SUMMARY=results/summary.md
FILE=/data/events/events.csv

c() { docker compose exec -T client "$@"; }
fail() { echo "::error::часть 1: $*"; exit 1; }

c hdfs dfs -ls -h /data/events | tee "$R/0-ls.txt"
c report.py fsck "$FILE" | tee "$R/1-fsck.txt"

for mode in no-combiner combiner; do
  c run-job.sh "$mode" | tee "$R/2-job-$mode.log"
  c report.py check "/out/events-by-type-$mode" "/tmp/job-$mode.log" | tee "$R/2-check-$mode.txt"
done
c report.py compare /tmp/job-no-combiner.log /tmp/job-combiner.log | tee "$R/2-combiner.txt"

# проверки: report.py check сверил результат и счётчики с манифестом, compare - эффект combiner
blocks=$(sed -n 's/.*Total blocks (validated):[[:space:]]*\([0-9]*\).*/\1/p' "$R/1-fsck.txt" | head -1)
grep -q '^Status: HEALTHY' "$R/1-fsck.txt" || fail "fsck: файл не HEALTHY"
grep -Eq '^Under-replicated blocks:[[:space:]]+0 ' "$R/1-fsck.txt" || fail "fsck: есть under-replicated блоки"
[ "${blocks:-0}" -ge 7 ] || fail "fsck: блоков ${blocks:-0}, ожидалось не меньше 7 по 32 МБ"
grep -q '^реплик на DataNode: datanode-1 [0-9]*, datanode-2 [0-9]*, datanode-3 [0-9]*$' "$R/1-fsck.txt" ||
  fail "fsck: реплики не на всех трёх DataNode"
{
  echo "### Часть 1: Hadoop"
  echo
  echo "* файл: $(awk '/events.csv$/ {print $5, $6}' "$R/0-ls.txt"), блоков: ${blocks:-н/д}"
  echo
  echo '```text'
  cat "$R/2-combiner.txt"
  echo '```'
  echo
} >>"$SUMMARY"
