#!/usr/bin/env bash
# Record docs/screencast.mp4 on the real desktop: demo.sh runs in a fullscreen Ptyxis terminal,
# the screen is recorded by GNOME Shell (org.gnome.Shell.Screencast via screenrec.py), then
# converted to H.264.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$HERE/../.." && pwd)
out=${1:-$ROOT/docs/screencast.mp4}
tmp=$(mktemp -d)

# terminal first (waits for "go"), so the recording starts on the terminal, not on the desktop
inner=$(printf 'clear; until [ -e %q/go ]; do sleep 0.1; done; bash %q; touch %q/done; sleep 600' "$tmp" "$HERE/demo.sh" "$tmp")
ptyxis -s --fullscreen -T hw3 -d "$ROOT" -- bash -c "$inner" >/dev/null 2>&1 &
pid=$!
sleep 3
python3 "$HERE/screenrec.py" "$tmp/cast.webm" >/dev/null &
rec=$!
until [ -e "$tmp/cast.webm.started" ]; do sleep 0.1; done
sleep 0.5
touch "$tmp/go"
until [ -e "$tmp/done" ]; do sleep 0.5; done
sleep 1
kill -INT "$rec"; wait "$rec"
kill "$pid" 2>/dev/null || true
sleep 1
ffmpeg -loglevel error -y -i "$(ls "$tmp"/cast.webm* | grep -v started | head -1)" -c:v libx264 -preset slow -crf 22 -pix_fmt yuv420p \
  -movflags +faststart -an "$out"
rm -r "$tmp"
echo "saved $out ($(ffprobe -v error -show_entries format=duration -of csv=p=0 "$out") s)"
