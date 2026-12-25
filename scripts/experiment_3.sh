#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
title "03 / Partition key comparison"
for mode in user_id none; do
    start_lab "$mode"
    sleep 20
    finish_lab
    sql "SELECT 'Users in multiple partitions: ' || count(*) FROM
        (SELECT user_id FROM processed_events GROUP BY user_id
         HAVING count(DISTINCT partition_id)>1) AS users"
    if [[ $mode == user_id ]]; then
        quiet down -v
    fi
done
