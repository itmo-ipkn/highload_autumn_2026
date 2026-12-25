#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
leaders() {
    dc exec -T kafka-3 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-3:9092 \
        --describe --topic events 2>>"$work/log" |
        awk '/Partition:/{printf "P%s leader=%s ISR=%s  ",$4,$6,$10; n++; if(split($10,a,",")==3) full++}
             END{print ""; exit (n!=3 || (require_full && full!=3))}' require_full="${1:-0}"
}
progress() {
    local before
    before=$(rows)
    sleep 5
    echo "Sink rows over 5s: $before -> $(rows)"
}
title "02 / Broker failures"
start_lab user_id
leaders
title "Stopping kafka-1"
quiet stop kafka-1
sleep 3
leaders
progress
title "Stopping kafka-2 | one broker left"
quiet stop -t 8 kafka-2
sleep 3
progress
dc logs --no-log-prefix producer-1 | sed -n 's/Disconnected:.*/Disconnected/p' | tail -2
title "Restoring kafka-1 and kafka-2"
quiet start kafka-1
quiet start kafka-2
sleep 12
for attempt in {1..10}; do
    if leaders 1; then break; fi
    case $attempt in
        1) sleep 8 ;;
        2) title "ISR incomplete; restarting kafka-3"
           quiet restart -t 5 kafka-3
           sleep 12 ;;
        10) echo "ISR not restored" >&2; exit 1 ;;
        *) sleep 3 ;;
    esac
done
finish_lab
