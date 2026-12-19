#!/bin/sh
# Exercise Docker's running/exited container semantics in a disposable project.
set -eu
tmp=$(mktemp -d)
compose() { docker compose -p "hw3-wait-test-$$" -f "$tmp/compose.yaml" "$@"; }
wait_init() { sh scripts/wait-hadoop-init.sh -p "hw3-wait-test-$$" -f "$tmp/compose.yaml"; }
job="hw3-wait-test-$$-job"
cleanup() { docker rm -f "$job" >/dev/null 2>&1 || :; compose down >/dev/null; rm -rf "$tmp"; }
trap cleanup EXIT
cat >"$tmp/compose.yaml" <<'EOF'
services:
  hadoop-init:
    image: redis:7.4.2-alpine
    entrypoint: [sh, -c]
    command: ['while [ ! -f /tmp/finish ]; do sleep 0.1; done; exit $${INIT_STATUS}']
    environment:
      INIT_STATUS: ${INIT_STATUS:-0}
EOF
expect_failure() {
  if wait_init >"$tmp/result" 2>&1; then echo 'unexpected wait success' >&2; exit 1; fi
  grep -F "$1" "$tmp/result"
}
expect_failure 'container not found'
compose run --name "$job" -T hadoop-init 'exit 0'
expect_failure 'container not found'
docker rm "$job" >/dev/null
export INIT_STATUS=0
compose create hadoop-init
expect_failure 'is created'
compose up -d
wait_init & waiter=$!
compose exec -T hadoop-init touch /tmp/finish
wait "$waiter"
compose run -d --name "$job" hadoop-init 'sleep 20; exit 7'
wait_init
test "$(docker inspect --format '{{.State.Running}}' "$job")" = true
docker rm -f "$job" >/dev/null
export INIT_STATUS=9
compose up -d
compose exec -T hadoop-init touch /tmp/finish
docker wait "$(compose ps --all --quiet hadoop-init)" >/dev/null
expect_failure 'exited with status 9'
compose up -d --scale hadoop-init=2
expect_failure 'multiple regular containers'
