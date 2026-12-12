#!/usr/bin/env bash
# Run a command in a real fullscreen terminal (Ptyxis) and take a screenshot when it finishes.
#   shot.sh <out.png> <workdir> '<command>' [extra seconds to wait before the shot]
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
out=$1; dir=$(realpath "$2"); cmd=$3; extra=${4:-0}
marker=$(mktemp -u "${TMPDIR:-/tmp}/shot.XXXXXX")
prompt="$(basename "$dir")"
inner=$(printf 'clear; printf "\\e[1;34m~/hw3/%s\\e[0m \\e[1;32m$\\e[0m %%s\\n" %q; %s; touch %q; sleep 600' \
  "$prompt" "$cmd" "$cmd" "$marker")
ptyxis -s --fullscreen -T "hw3" -d "$dir" -- bash -c "$inner" >/dev/null 2>&1 &
pid=$!
for i in $(seq 1 900); do [ -e "$marker" ] && break; sleep 0.5; done
sleep $(( 2 + extra ))
"$HERE/grab.sh" "$out"
kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true
rm -f "$marker"
