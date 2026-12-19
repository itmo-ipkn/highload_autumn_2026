#!/bin/sh
set -eu
exec go test -mod=readonly -tags integration -count=1 -run "^TestRedisLeaderboard$" ./integration
