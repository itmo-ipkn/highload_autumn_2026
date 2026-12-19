#!/usr/bin/env python3
import os
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KEY = 'hw3:test:leaderboard'
project = os.environ.get('COMPOSE_PROJECT_NAME')
n = int(os.getenv('REDIS_USERS', '1000'))
vus = int(os.getenv('REDIS_VUS', '10'))
iterations = int(os.getenv('REDIS_ITERATIONS', '5000'))
if not (10 <= n <= 100000 and 1 <= vus <= iterations):
    raise SystemExit('Require 10 <= REDIS_USERS <= 100000 and 1 <= REDIS_VUS <= REDIS_ITERATIONS')
if n + iterations > 2**53 - 1:
    raise SystemExit('Require REDIS_USERS + REDIS_ITERATIONS <= 2^53 - 1 for exact integer scores')
out = ROOT / 'evidence/redis' / datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
out.mkdir(parents=True)
print(out, flush=True)


def compose_run(*args, stdin=None, **options):
    return subprocess.run(['docker', 'compose', *(['-p', project] if project else []), '-f', 'compose.redis.yaml', *args],
                          cwd=ROOT, input=stdin, text=True, stdout=subprocess.PIPE,
                          env={**os.environ, 'COMPOSE_REMOVE_ORPHANS': '0'}, **options)


def compose(*args, stdin=None):
    return compose_run(*args, stdin=stdin, check=True).stdout.strip()


def cli(*args, stdin=None):
    return compose('exec', '-T', 'redis', 'redis-cli', '--raw', '-e', *args, stdin=stdin)


def load(report, v, i):
    result = compose_run('run', '--rm', '--no-deps', '-T', '-e', f'REDIS_USERS={n}', '-e', f'REDIS_VUS={v}',
                         '-e', f'REDIS_ITERATIONS={i}', 'redis-k6', stderr=subprocess.STDOUT)
    record(report, result.stdout.rstrip('\n'))
    if result.returncode:
        raise SystemExit(result.returncode)


def counts():
    info = cli('INFO', 'commandstats')
    return {cmd: int(re.search(rf'^cmdstat_{cmd}:calls=(\d+)', info, re.M)[1]) for cmd in ('zadd', 'zrevrange')}


def record(file, text):
    print(text, flush=True)
    with (out / file).open('a') as f:
        print(text, file=f)


def verify(stage):
    card = cli('ZCARD', KEY)
    raw = cli('ZREVRANGE', KEY, '0', '-1', 'WITHSCORES').splitlines()
    rounds, extra = divmod(iterations, n)
    ranking = sorted(((i + n * (rounds + (i <= extra)), i) for i in range(1, n+1)), reverse=True)
    expected = [str(x) for score, member in ranking for x in (member, score)]
    record('03-persistence.txt', f'{stage}  container={compose("ps", "-q", "redis")[:12]}\n'
           f'ZCARD expected={n} actual={card}\n' + '\n'.join(
               label + ': ' + ' '.join(f'{a}:{b}' for a,b in zip(items[:20:2], items[1:20:2]))
               for label, items in [('expected', expected), ('actual  ', raw)]))
    if card != str(n) or raw != expected:
        raise SystemExit('Leaderboard mismatch')
    record('03-persistence.txt', f'Full ranking matched: {n} member:score pairs')


compose('up', '-d', '--wait', 'redis')
cli('DEL', KEY)
for first in range(1, n+1, 1000):
    entries = [str(i) for i in range(first, min(first+1000, n+1)) for _ in range(2)]
    cli('ZADD', KEY, *entries)
load('smoke.txt', 1, 1)
cli('ZADD', KEY, 'XX', '1', '1')  # Undo the smoke iteration before measuring.
before = counts()
load('02-load.txt', vus, iterations)
after = counts()
config = cli('CONFIG', 'GET', 'appendonly', 'appendfsync', 'maxmemory', 'maxmemory-policy').splitlines()
settings = dict(zip(config[::2], config[1::2]))
record('01-settings.txt', f'project={project or "Compose default"}  Redis 7.4.2 / k6 0.57.0\nusers={n} vus={vus} iterations={iterations}\n' +
       '\n'.join(f'{k}={v}' for k,v in settings.items()) + '\nINFO commandstats (after smoke -> after load)\n' +
       '\n'.join(f'{k}: {before[k]} -> {after[k]}  delta={after[k]-before[k]}' for k in before))
for key, expected in {'appendonly': 'yes', 'appendfsync': 'everysec', 'maxmemory': str(128 * 1024**2), 'maxmemory-policy': 'noeviction'}.items():
    if settings.get(key) != expected:
        raise SystemExit(f'Redis {key}: expected {expected}, got {settings.get(key)!r}')
if any(after[k]-before[k] != iterations for k in before):
    raise SystemExit('Unexpected commandstats delta')
verify('After load')
compose('up', '-d', '--force-recreate', '--wait', 'redis')
verify('After recreate (no seed)')
