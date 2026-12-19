#!/bin/sh
set -eu
client=$(dirname "$0")/clickhouse-client.sh
case "$#:${1:-}" in
  0:) ;;
  1:--ready) exec docker compose exec -T clickhouse sh /usr/local/bin/clickhouse-ready.sh ;;
  *) echo 'usage: clickhouse-check.sh [--ready]' >&2; exit 2 ;;
esac
check() {
  actual=$("$client" "$1" -q "$2")
  printf '%s: %s\n' "$2" "$actual"
  [ "$actual" = "$3" ] || { echo "expected: $3" >&2; exit 1; }
}
check analyst_ro "SELECT concat(toString(count()), '/', toString(uniqExact(toYYYYMM(event_time))), '/', toString(min(user_id)), '/', toString(max(user_id)), '/', toString(countIf(event_type IN ('view','click') AND amount != 0)), '/', toString(uniqExact(event_type))) FROM events" '10000000/3/1/100000/0/5'
distribution=$("$client" analyst_ro -q 'SELECT event_type, count() AS events, 100 * events / sum(events) OVER () AS pct FROM events GROUP BY event_type ORDER BY events DESC FORMAT TSVWithNames')
printf '%s\n' "$distribution"
printf '%s\n' "$distribution" | awk -F '\t' '
  BEGIN { weight["view"]=55; weight["click"]=25; weight["add_to_cart"]=10; weight["purchase"]=8; weight["refund"]=2 }
  NR > 1 {
    if (!($1 in weight)) { print "unexpected event:", $1; bad=1; next }
    if ($3 < weight[$1]-0.5 || $3 > weight[$1]+0.5) {
      print $1 ": expected", weight[$1] "% +/- 0.5 pp, got", $3 "%"; bad=1
    }
    delete weight[$1]
  }
  END { for (name in weight) { print "missing event:", name; bad=1 }; exit bad }
' >&2


check analyst_ro "SELECT arrayStringConcat(arraySort(groupArray(concat(name,'=',value))), ',') FROM system.settings WHERE name IN ('readonly','max_memory_usage','max_execution_time')" 'max_execution_time=30,max_memory_usage=2000000000,readonly=1'
check default "SELECT count() FROM system.quotas q INNER JOIN system.quota_limits l ON q.name=l.quota_name WHERE q.name='analyst_hourly' AND has(q.apply_to_list,'analyst_ro') AND l.duration=3600 AND l.max_queries=100" 1
# Empty SELECT makes this probe non-destructive even if access is accidentally granted.
if error=$("$client" analyst_ro -q 'INSERT INTO events SELECT * FROM events LIMIT 0' 2>&1); then
  echo 'unexpected INSERT permission' >&2; exit 1
fi
case "$error" in
  *READONLY*|*ACCESS_DENIED*) printf '%s\n' "$error" ;;
  *) printf 'unexpected failure: %s\n' "$error" >&2; exit 1 ;;
esac
