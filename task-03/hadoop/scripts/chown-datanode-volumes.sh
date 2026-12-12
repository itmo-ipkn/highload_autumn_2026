#!/bin/bash
set -e
for dir in /dn1 /dn2 /dn3; do
  mkdir -p "${dir}"
  chown -R hadoop:hadoop "${dir}"
  echo "Fixed ownership on ${dir}"
done
