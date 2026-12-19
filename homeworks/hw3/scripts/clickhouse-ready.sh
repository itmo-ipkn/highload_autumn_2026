#!/bin/sh
set -eu
# The entrypoint also starts a temporary server while running init scripts.
grep -q clickhouse /proc/1/comm
ready=$(clickhouse-client --user default -q 'SELECT count() >= 10000000 FROM default.events')
[ "$ready" = 1 ]
