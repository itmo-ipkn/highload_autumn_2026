#!/usr/bin/env python3
"""Combiner И reducer части 1 — один скрипт на две роли.

Вход:  <тип>\\t<count>\\t<копейки>
Выход: <тип>\\t<count>\\t<копейки>   (тот же формат — поэтому годится и в combiner)

Свёртка допустима как combiner, потому что (count, sum) ассоциативны и коммутативны.
Для среднего арифметического так нельзя: среднее из средних не равно среднему.
"""

import sys
from collections import defaultdict

BAD_LINE_COUNTER = "reporter:counter:etl,agg_bad_lines,1"


def main():
    acc = defaultdict(lambda: [0, 0])  # тип -> [count, копейки]
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        parts = line.split("\t")
        if len(parts) != 3:
            sys.stderr.write(BAD_LINE_COUNTER + "\n")
            continue
        event_type, count, cents = parts
        try:
            bucket = acc[event_type]
            bucket[0] += int(count)
            bucket[1] += int(cents)
        except ValueError:
            sys.stderr.write(BAD_LINE_COUNTER + "\n")

    for event_type in sorted(acc):
        count, cents = acc[event_type]
        print(f"{event_type}\t{count}\t{cents}")


if __name__ == "__main__":
    main()
