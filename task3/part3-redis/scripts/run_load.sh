#!/usr/bin/env bash
# Часть 3: сборка load-tool'а (в контейнере Maven) и прогон rate limiter'а.
# Запускается НА ХОСТЕ из папки part3-redis.
set -euo pipefail

HERE="$(cd "$(dirname "$0")/.." && pwd)"

echo "===== 1. Сборка ratelimit-load.jar в контейнере Maven ====="
# MSYS_NO_PATHCONV — только для docker run, иначе Git Bash портит -v пути
MSYS_NO_PATHCONV=1 docker run --rm \
  -v "$HERE:/src:ro" \
  -v ratelimit_m2:/root/.m2 \
  -v "$HERE/target:/src-target" \
  -w //work maven:3.9-eclipse-temurin-17 bash -c \
  "cp -r /src/src /src/pom.xml . && mvn -q package -DskipTests && cp target/ratelimit-load.jar /src-target/"

echo
echo "===== 2. Redis INFO до нагрузки ====="
docker exec redis-server redis-cli INFO persistence | grep -E "aof_enabled|aof_last_write_status"
docker exec redis-server redis-cli INFO memory | grep -E "used_memory_human|maxmemory_human|maxmemory_policy"

echo
echo "===== 3. Прогон: 8 потоков × 5000 ops, лимит 100 req/60s, 200 пользователей ====="
java -jar "$HERE/target/ratelimit-load.jar" localhost 6379 8 5000 100 60 2>&1 | grep -v SLF4J

echo
echo "===== 4. Жёсткий лимит 20 req/60s ====="
docker exec redis-server redis-cli --scan --pattern 'ratelimit:*' \
  | xargs -r docker exec -i redis-server redis-cli DEL > /dev/null 2>&1 || true
java -jar "$HERE/target/ratelimit-load.jar" localhost 6379 8 6250 20 60 2>&1 | grep -v SLF4J

echo
echo "===== 5. Состояние Redis после нагрузки ====="
docker exec redis-server redis-cli INFO stats | grep -E "total_commands_processed|evicted_keys|expired_keys"
docker exec redis-server redis-cli INFO keyspace | grep -E "^db0" || echo "(keyspace пуст)"
docker exec redis-server redis-cli CONFIG GET appendonly appendfsync maxmemory-policy
echo "LOAD_TEST_DONE"
