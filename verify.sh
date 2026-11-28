#!/usr/bin/env bash
set -euo pipefail

: "${GITHUB_LOGIN:?set GITHUB_LOGIN to your GitHub login before running verify}"

printf 'GitHub login: %s | verified at %s\n' "$GITHUB_LOGIN" "$(date -u '+%Y-%m-%d %H:%M:%S UTC')"

cd "$(dirname "$0")"
docker compose --profile tools run --rm verify
