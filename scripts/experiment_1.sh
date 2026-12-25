#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
title "01 / Consumer failure"
start_lab user_id
show_group
p=$(awk '$5=="consumer-2"{print $1}' "$work/group")
title "SIGKILL consumer-2 | partition $p"
quiet kill -s SIGKILL consumer-2
dc logs --no-log-prefix consumer-2 | grep 'Committed next offsets' | tail -1
sql "SELECT 'Last sink offset: ' || max(kafka_offset) FROM processed_events WHERE partition_id=$p AND consumer_id=2"
wait_group 2
show_group
owner=$(awk -v p="$p" '$1==p{print $5}' "$work/group")
dc logs --no-log-prefix "$owner" | grep "Starting partition=$p " | tail -1
finish_lab
