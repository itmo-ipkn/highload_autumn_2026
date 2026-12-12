#!/usr/bin/env bash
# Open a normal (maximized) Ptyxis window and let typist.py type a scenario into a real
# interactive bash. Screenshots are taken when the scenario asks (#shot / #watch), and with
# --record the whole session is recorded as a video.
#   session.sh screenshots.scenario                 -> docs/img/<name>.png
#   session.sh screencast.scenario --record out.mp4 -> screen recording of the session
# Don't touch the computer while it runs.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$HERE/../.." && pwd)
scenario=$(realpath "$1"); rec_out=${3:-}
ctl=$(mktemp -d)

# keep the screen from dimming / locking while nobody touches the keyboard
gnome-session-inhibit --inhibit idle --reason "recording a terminal session" --inhibit-only >/dev/null 2>&1 &
inhibit=$!
trap 'kill "$inhibit" 2>/dev/null || true' EXIT

ptyxis -s --maximize -d "$ROOT" -- python3 "$HERE/typist.py" "$scenario" "$ctl" >/dev/null 2>&1 &
term=$!
sleep 2.5
if [ -n "$rec_out" ]; then
  python3 "$HERE/screenrec.py" "$ctl/cast.webm" >/dev/null &
  rec=$!
  until [ -e "$ctl/cast.webm.started" ]; do sleep 0.1; done
fi
touch "$ctl/started"

while [ ! -e "$ctl/done" ]; do
  for req in "$ctl"/*.req; do
    [ -e "$req" ] || continue
    name=$(basename "$req" .req)
    sleep 0.3
    "$HERE/grab.sh" "$ROOT/docs/img/$name.png"
    rm "$req"; touch "$ctl/$name.ack"
  done
  sleep 0.2
done

if [ -n "$rec_out" ]; then
  sleep 1
  kill -INT "$rec"; wait "$rec"
  ffmpeg -loglevel error -y -i "$(ls "$ctl"/cast.webm* | grep -v started | head -1)" -c:v libx264 -preset slow \
    -crf 22 -pix_fmt yuv420p -movflags +faststart -an "$rec_out"
  echo "saved $rec_out ($(ffprobe -v error -show_entries format=duration -of csv=p=0 "$rec_out") s)"
fi
kill "$term" 2>/dev/null || true
rm -r "$ctl"
