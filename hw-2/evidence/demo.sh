#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
printf "\033[2J\033[H"
cat demo-1.txt
sleep 18
printf "\033[2J\033[H"
cat demo-2.txt
sleep 18
printf "\033[2J\033[H"
cat demo-3.txt
sleep 18
