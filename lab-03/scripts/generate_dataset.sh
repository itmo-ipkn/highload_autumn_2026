#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

OUTPUT=data/events.csv
echo "[gen] generating dataset -> $OUTPUT"
uv run python src/lab03/generator.py --output "$OUTPUT" "$@"
echo "[gen] ready: $(du -h "$OUTPUT" | cut -f1), $(wc -l < "$OUTPUT") lines"
