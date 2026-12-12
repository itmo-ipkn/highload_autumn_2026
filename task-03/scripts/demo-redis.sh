#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

redis_cli() {
  timeout 10s docker compose exec -T redis redis-cli "$@" < /dev/null
}

printf 'REDIS: количество участников\n'
redis_cli ZCARD homework:leaderboard

printf '\nТоп-10: участник и score\n'
redis_cli --raw ZREVRANGE homework:leaderboard 0 9 WITHSCORES | paste - -

python3 - <<'METRICS'
import json
from pathlib import Path

print('\nРезультаты выполненных нагрузочных прогонов:')
print('connections  operations     ops/s  p95_ms  errors  top10_ok')

for concurrency in (1, 10, 50):
    data = json.loads(Path(f'artifacts/redis-c{concurrency}.json').read_text())
    print(
        f"{concurrency:11}  {data['measured_operations']:10}  "
        f"{data['operations_per_second']:8.2f}  "
        f"{data['p95_ms']:6.3f}  {data['errors']:6}  "
        f"{data['correct_top10']}"
    )
METRICS
