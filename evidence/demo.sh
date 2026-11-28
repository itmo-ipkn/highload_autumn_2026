#!/usr/bin/env bash
# Short terminal walkthrough of the three failure experiments.
set -u
cd "$(dirname "$0")/.."

section() {
  clear
  printf '\033[1;36m%s\033[0m\n\n' "$1"
  sleep 1
}

section '1/4  KEY_MODE=user_id: baseline'
fold -w 140 -s evidence/shot43a.txt | head -8
sleep 9

section '2/4  kill -9 consumer-1: rebalance and offsets'
fold -w 140 -s evidence/shot41a.txt | head -22
sleep 9

section '2/4  verify after the consumer kill'
fold -w 140 -s evidence/shot41b.txt | head -10
sleep 6

section '3/4  kafka-1 and kafka-2 stopped: leader change, NOT_ENOUGH_REPLICAS'
fold -w 140 -s evidence/shot42a.txt | head -24
sleep 9

section '3/4  brokers back: ISR restored, verify'
fold -w 140 -s evidence/shot42b.txt | head -14
sleep 6

section '4/4  KEY_MODE=none: why ordering breaks'
fold -w 140 -s evidence/shot43b.txt | head -12
sleep 7

clear
printf '\033[1;32mDone.\033[0m\n'
sleep 2
