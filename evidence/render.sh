#!/usr/bin/env bash
# Render a captured terminal transcript as a PNG (no external Python deps).
set -euo pipefail

src=$1
out=$2
title=$3
font=$(fc-match -f '%{file}' 'JetBrains Mono' | head -1)
tmp=$(mktemp /tmp/hw2-shot.XXXXXX.txt)
trap 'rm -f "$tmp"' EXIT

# Strip ANSI colours, wrap overly long lines, keep the transcript readable.
sed -E 's/\x1B\[[0-9;]*[A-Za-z]//g' "$src" \
  | fold -w 150 -s \
  | head -47 > "$tmp"

convert -size 1600x1000 xc:'#0d1117' \
  -font "$font" -pointsize 16 -fill '#c9d1d9' \
  -gravity northwest -annotate +28+58 @"$tmp" \
  -fill '#58a6ff' -pointsize 19 -annotate +28+20 "$title" \
  -trim +repage -bordercolor '#0d1117' -border 20 \
  "$out"
