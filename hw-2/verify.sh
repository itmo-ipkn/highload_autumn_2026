#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
dc=(docker compose)
case "${1:-verify}" in
  verify) ;;
  failures) ;;
  *) echo 'usage: ./verify.sh [verify|failures]' >&2; exit 2 ;;
esac
"${dc[@]}" up -d consumer producer0 producer1 producer2
if [[ ${1:-} == failures ]]; then
  # Reuse the shard identity so Kafka fences any unfinished transaction.
  "${dc[@]}" restart producer0
  "${dc[@]}" restart consumer
fi
audit() {
  "${dc[@]}" run --no-deps --rm -T consumer verify
}
deadline=$((SECONDS + 300))
until audit; do
  if (( SECONDS >= deadline )); then
    "${dc[@]}" logs --tail=20 consumer producer0 producer1 producer2 >&2
    exit 1
  fi
  sleep 3
done
if [[ ${1:-} == failures ]]; then
  trap 'docker compose start broker3' EXIT
  "${dc[@]}" stop broker3
  audit
  "${dc[@]}" start broker3
  trap - EXIT
fi
