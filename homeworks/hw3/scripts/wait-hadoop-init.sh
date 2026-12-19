#!/bin/sh
set -eu
ids=$(docker compose "$@" ps --all --quiet hadoop-init)
id=
for candidate in $ids; do
  # A compose run --rm job may already be gone. An empty listing is not an error.
  regular=$(docker ps -aq --filter "id=$candidate" --filter label=com.docker.compose.oneoff=False)
  [ -n "$regular" ] || continue
  if [ -n "$id" ]; then
    echo 'hadoop-init: multiple regular containers in this Compose project' >&2
    exit 1
  fi
  id=$candidate
done
if [ -z "$id" ]; then
  echo 'hadoop-init: container not found in this Compose project' >&2
  exit 1
fi
state=$(docker inspect --format '{{.State.Status}}' "$id")
case "$state" in
  running|exited) ;;
  *) echo "hadoop-init: container $id is $state (expected running or exited)" >&2; exit 1 ;;
esac
status=$(docker wait "$id")
if [ "$status" != 0 ]; then
  echo "hadoop-init: container $id exited with status $status" >&2
  exit 1
fi
result=$(docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' "$id")
if [ "$result" != 'exited 0' ]; then
  echo "hadoop-init: container $id after wait: $result (expected exited 0)" >&2
  exit 1
fi
