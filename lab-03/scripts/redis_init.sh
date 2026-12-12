#!/bin/sh
set -eu

echo "redis_init server configuration:"
for setting in appendonly appendfsync dir maxmemory maxmemory-policy; do
  value=$(redis-cli -h redis CONFIG GET "$setting" | tail -n 1)
  echo "  $setting = $value"
done

echo "redis_init persistence:"
redis-cli -h redis INFO persistence |
  grep -E 'aof_enabled|aof_name|aof_last_bgrewrite_status|loading' | sed 's/^/  /'
