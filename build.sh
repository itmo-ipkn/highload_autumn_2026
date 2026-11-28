#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
./gradlew installDist --no-daemon --console=plain
