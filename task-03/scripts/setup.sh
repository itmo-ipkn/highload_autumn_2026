#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mkdir -p artifacts screenshots

if [ ! -f .env ]; then
  umask 077

  python3 - <<'PY'
import hashlib
import secrets
from pathlib import Path

admin = secrets.token_hex(24)
analyst = secrets.token_hex(24)
Path('.env').write_text(f'CLICKHOUSE_PASSWORD={admin}\nANALYST_PASSWORD={analyst}\n')
Path('clickhouse/analyst.sha256').write_text(hashlib.sha256(analyst.encode()).hexdigest() + '\n')
PY

  chmod 644 clickhouse/analyst.sha256
fi

if [ ! -f clickhouse/analyst.sha256 ]; then
  echo 'Missing analyst hash; restore it from the original setup' >&2
  exit 1
fi

python3 - <<'PY'
from pathlib import Path
import re

digest = Path('clickhouse/analyst.sha256').read_text().strip()

if not re.fullmatch('[a-f0-9]{64}', digest):
    raise SystemExit('Invalid analyst SHA-256 hash')

template = Path('clickhouse/init/02_users.sql.template').read_text()
Path('clickhouse/init/02_users.sql').write_text(template.replace('__ANALYST_HASH__', digest))
PY

chmod 644 clickhouse/init/02_users.sql

echo 'Local credentials prepared; .env is excluded from source control.'
