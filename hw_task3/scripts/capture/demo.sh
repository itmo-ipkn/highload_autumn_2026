#!/usr/bin/env bash
# Screencast scenario: real commands against the running stacks, ~80 s.
# Started by record-screencast.sh inside a fullscreen terminal.
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
banner() {  # banner <color> <part> <what is on the screen>
  clear
  printf '\n  \e[1;30;%sm  %s  \e[0m  \e[1m%s\e[0m\n\n' "$1" "$2" "$3"
}
run() {
  printf '\e[1;34m~/hw3/%s\e[0m \e[1;32m$\e[0m %s\n' "$(basename "$PWD")" "$1"
  eval "$1"
}

cd "$ROOT/hadoop"
banner 42 "1/3 HADOOP" "docker compose: NameNode + 3 DataNode + YARN; init-сервисы generator → hdfs-init → mapreduce завершились (exit 0)"
run "docker compose ps -a --format 'table {{.Service}}\t{{.Image}}\t{{.Status}}'"
sleep 3
banner 42 "1/3 HADOOP" "events.csv 220 МиБ в HDFS: 7 блоков по 32 МиБ, у каждого 3 реплики (datanode-1, -2, -3)"
run "bash scripts/show-fsck.sh"
sleep 4
banner 42 "1/3 HADOOP" "MapReduce: события и сумма amount по типам; битые строки — в Counter; combiner: в reducer 35 записей вместо 3,25 млн"
run "docker compose run --rm --no-deps mapreduce bash /opt/jobs/scripts/compare.sh 2>/dev/null"
sleep 5
banner 42 "1/3 HADOOP" "отказ datanode-3 (эксперимент проведён заранее, это его логи): чтение и задача работают, после возврата under-replicated = 0"
run "grep -hE '#####|live datanodes =|Under-replicated blocks|Average block replication|Missing blocks|lines in|completed successfully|live=' ../docs/logs/dn-*.txt"
sleep 6

cd "$ROOT/clickhouse"
banner 43 "2/3 CLICKHOUSE" "clickhouse-server:25.8.33.6 · events: 10 млн строк в 3 помесячных партициях · analyst_ro: только чтение, профиль и квота"
run "bash scripts/show-setup.sh | grep -v '^$'"
sleep 5
banner 43 "2/3 CLICKHOUSE" "запросы от analyst_ro: топ-10 пользователей по сумме покупок и quantiles(0.5, 0.9, 0.99)(amount) по странам"
run "bash scripts/query.sh q2_top_buyers.sql"
run "bash scripts/query.sh q3_quantiles_by_country.sql"
sleep 6

cd "$ROOT/redis"
banner 41 "3/3 REDIS" "redis 7.4.2: AOF (appendonly yes), maxmemory 128mb, volatile-ttl; данные переживают рестарт"
run "bash scripts/show-config.sh"
sleep 3
banner 41 "3/3 REDIS" "rate limiter INCR + EXPIRE, 20 запросов/с на клиента: 45 обычных клиентов проходят, 5 ботов упираются в лимит"
run "docker compose run --rm -e DURATION_SEC=10 loadgen 2>/dev/null"
sleep 5
banner 41 "3/3 REDIS" "проверка по всем прогонам, включая 3 генератора одновременно: ни в одном окне не больше 20 разрешённых запросов"
run "docker compose run --rm loadgen verify 2>/dev/null"
sleep 4
