#!/usr/bin/env bash
# Часть 1, эксперимент: отказ DataNode.
#   1. стоп datanode-3: fsck и чтение сразу, пока NameNode считает узел живым;
#   2. узел признан мёртвым: fsck, чтение, задача MapReduce;
#   3. возврат узла с теми же данными: сколько ждать полной репликации;
#   4. возврат узла с пустым диском: NameNode копирует реплики заново.
set -euo pipefail
cd "$(dirname "$0")/.."

R=results/part1
mkdir -p "$R"
SUMMARY=results/summary.md
FILE=/data/events/events.csv
DN=datanode-3

c() { docker compose exec -T client "$@"; }
now() { date -u +%T; }
log() { echo "[$(now)] $*" | tee -a "$R/3-timeline.txt"; }
live() {
  c curl -s 'http://namenode:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState' |
    jq -r '.beans[0].NumLiveDataNodes'
}
# under-replicated по fsck всей ФС. JMX UnderReplicatedBlocks - это очередь репликации:
# она пополняется только проверкой мёртвых узлов раз в recheck-interval, позже,
# чем NumLiveDataNodes станет меньше
under() {
  c hdfs fsck / 2>/dev/null | sed -n 's/.*Under-replicated blocks:[[:space:]]*\([0-9]*\).*/\1/p'
}
# wait_for <функция> <-eq|-gt> <значение> [лимит, с]: печатает секунды ожидания
wait_for() {
  local fn=$1 op=$2 want=$3 limit=${4:-300} start=$SECONDS v
  while true; do
    v=$($fn)
    if [ -n "$v" ]; then
      case $op in
        -eq) [ "$v" -eq "$want" ] && break ;;
        -gt) [ "$v" -gt "$want" ] && break ;;
      esac
    fi
    if [ $((SECONDS - start)) -ge "$limit" ]; then
      echo "::error::$fn $op $want не дождались за $limit с (сейчас $v)" >&2
      return 1
    fi
    sleep 2
  done
  echo $((SECONDS - start))
}
# чтение всего файла в /tmp/read.csv клиента: md5, байт, код, секунды, первое расхождение
# с копией, снятой до отказа (cmp). Лог клиента HDFS (stderr) - в $1
read_file() {
  c bash -c "s=\$SECONDS; hdfs dfs -cat $FILE >/tmp/read.csv 2>/tmp/read.err; \
    rc=\$?; sec=\$((SECONDS - s)); \
    diff=\$(cmp /tmp/before.csv /tmp/read.csv 2>&1 | head -1); \
    echo \"\$(md5sum </tmp/read.csv | cut -d' ' -f1) \$(stat -c %s /tmp/read.csv) \$rc \$sec \${diff:-нет}\""
  c cat /tmp/read.err >"$1"
}
check_read() {
  local out sum bytes rc sec diff errs
  # не через < <(...): read вернётся раньше, чем read_file допишет лог клиента
  out=$(read_file "$1")
  read -r sum bytes rc sec diff <<<"$out"
  errs=$(grep -cE 'WARN|ERROR|Exception' "$1" || true)
  log "чтение файла: $sec с, код $rc, $bytes байт, md5 $([ "$sum" = "$expected_md5" ] && echo совпадает || echo "НЕ совпадает"), расхождение с копией: $diff; WARN/ERROR в логе клиента: $errs ($(basename "$1"))"
}
expected_md5=$(c hdfs dfs -cat /data/events/_manifest.json | jq -r .md5)
# копия до отказа - эталон для cmp
c bash -c "hdfs dfs -cat $FILE >/tmp/before.csv && md5sum </tmp/before.csv" >"$R/3-before-md5.txt"

: >"$R/3-timeline.txt"
log "старт: живых DataNode $(live), under-replicated $(under), md5 по манифесту $expected_md5"

# 1. стоп: NameNode ещё считает узел живым
docker compose stop "$DN" >/dev/null
stopped=$SECONDS
log "docker compose stop $DN"
log "сразу после стопа: живых $(live), under-replicated $(under)"
c report.py fsck "$FILE" >"$R/3a-fsck-just-stopped.txt"
check_read "$R/3a-read-just-stopped.err"

# 2. узел признан мёртвым
wait_for live -eq 2 300 >/dev/null
log "NumLiveDataNodes = 2 через $((SECONDS - stopped)) с после стопа"
wait_for under -gt 0 120 >/dev/null
log "блоки встали в очередь: under-replicated $(under) через $((SECONDS - stopped)) с после стопа"
c report.py fsck "$FILE" | tee "$R/3b-fsck-dead.txt"
check_read "$R/3b-read-dead.err"
c run-job.sh combiner /out/during-failure | tee "$R/3c-job-during-failure.log"
c report.py check /out/during-failure /tmp/job-combiner.log | tee "$R/3c-check-during-failure.txt"
log "задача MapReduce при 2 из 3 DataNode: $(tail -1 "$R/3c-check-during-failure.txt")"
c hdfs fsck /out/during-failure -files -blocks -locations >"$R/3c-fsck-output.txt" || true
log "выход задачи: $(grep -o 'Under-replicated blocks:.*' "$R/3c-fsck-output.txt" | head -1 | tr -s '\t ' ' ')"

# 3. возврат с теми же данными
docker compose start "$DN" >/dev/null
log "docker compose start $DN"
t=$(wait_for live -eq 3 300)
log "$DN снова живой через $t с"
t=$(wait_for under -eq 0 600)
log "under-replicated 0 ещё через $t с"
c report.py fsck "$FILE" | tee "$R/3d-fsck-back.txt"

# 4. возврат с пустым диском
docker compose stop "$DN" >/dev/null
stopped=$SECONDS
wait_for live -eq 2 300 >/dev/null
wait_for under -gt 0 120 >/dev/null
log "$DN снова остановлен, через $((SECONDS - stopped)) с under-replicated $(under)"
volume=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/data/dn"}}{{.Name}}{{end}}{{end}}' \
  "$(docker compose ps -aq "$DN")")
docker compose rm -f "$DN" >/dev/null
docker volume rm "$volume" >/dev/null
docker compose up -d --no-deps "$DN" >/dev/null
started=$SECONDS
log "volume $volume удалён, $DN поднят с пустым диском"
wait_for live -eq 3 300 >/dev/null
log "$DN живой через $((SECONDS - started)) с, under-replicated $(under)"
c report.py fsck "$FILE" >"$R/3e-fsck-copying.txt"
wait_for under -eq 0 600 >/dev/null
log "все реплики скопированы на пустой $DN через $((SECONDS - started)) с после старта"
c report.py fsck "$FILE" | tee "$R/3e-fsck-rereplicated.txt"

{
  echo "### Часть 1: отказ DataNode"
  echo
  echo '```text'
  cat "$R/3-timeline.txt"
  echo '```'
  echo
} >>"$SUMMARY"
