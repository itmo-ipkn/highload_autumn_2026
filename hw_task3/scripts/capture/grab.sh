#!/usr/bin/env bash
# Lossless screenshot of the real GNOME screen: record ~1 s as a stream of PNG frames with
# screenrec.py (org.gnome.Shell.Screencast) and keep the last frame.      grab.sh out.png
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
out=$(realpath -m "$1")
tmp=$(mktemp -d)
python3 "$HERE/screenrec.py" "$tmp/shot" --png >/dev/null &
pid=$!
until [ -e "$tmp/shot.started" ]; do kill -0 "$pid" 2>/dev/null || { echo "recording failed" >&2; exit 1; }; sleep 0.1; done
sleep 1.2
kill -INT "$pid"; wait "$pid"
python3 - "$(ls "$tmp"/shot* | grep -v started | head -1)" "$out" <<'PY'
import sys
data = open(sys.argv[1], "rb").read()
start = data.rfind(b"\x89PNG\r\n\x1a\n")
end = data.find(b"IEND", start) + 8
open(sys.argv[2], "wb").write(data[start:end])
PY
rm -r "$tmp"
echo "saved $out"
