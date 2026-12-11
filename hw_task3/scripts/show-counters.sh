#!/usr/bin/env bash
# Печатает счётчики двух прогонов MapReduce для сравнения с combiner и без него.
set -euo pipefail

for service in mapreduce-job mapreduce-job-combiner; do
    echo "== ${service}"
    docker compose logs "${service}" 2>&1 |
        grep -E "Map output records=|Combine output records=|Reduce input records=|Reduce shuffle bytes=" |
        tail -n 4
    echo
done
