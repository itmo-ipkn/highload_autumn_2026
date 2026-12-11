#!/usr/bin/env sh
set -eu

engine=${CONTAINER_ENGINE:-docker}
case "$engine" in
  docker|podman) ;;
  *) printf 'Unsupported CONTAINER_ENGINE: %s\n' "$engine" >&2; exit 2 ;;
esac

cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
exec "$engine" compose "$@"
