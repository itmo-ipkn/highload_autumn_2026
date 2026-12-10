#!/usr/bin/env python3
"""Reduce и combiner для Hadoop Streaming.

Вход отсортирован по ключу: "type<TAB>count<TAB>amount_cents".
- без аргументов (combiner): выход в том же формате, что у mapper;
- с --final (reducer): "type<TAB>count<TAB>amount" с суммой в рублях.

Сумма копится в целых копейках. Только stdlib, Python 3.10.
"""

import sys


def reduce_sorted(lines):
    current = None
    count = cents = 0
    for raw in lines:
        kind, c, a = raw.rstrip("\r\n").split("\t")
        if kind != current:
            if current is not None:
                yield current, count, cents
            current, count, cents = kind, 0, 0
        count += int(c)
        cents += int(a)
    if current is not None:
        yield current, count, cents


def fmt_amount(cents: int) -> str:
    return f"{cents // 100}.{cents % 100:02d}"


def run(stdin, stdout, final: bool) -> None:
    for kind, count, cents in reduce_sorted(stdin):
        value = fmt_amount(cents) if final else str(cents)
        stdout.write(f"{kind}\t{count}\t{value}\n")


if __name__ == "__main__":
    run(sys.stdin, sys.stdout, "--final" in sys.argv[1:])
