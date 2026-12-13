#!/usr/bin/env python3
"""Streaming mapper: читает CSV-строки, валидирует, отдаёт "type\tamount".

Битые строки (неверное число полей, нечисловой user_id/amount, неизвестный
тип) пропускаются и учитываются в пользовательском счетчике hw3.bad_rows.
"""
import sys

VALID_TYPES = {"view", "click", "add_to_cart", "purchase", "refund"}

bad = 0
for raw in sys.stdin:
    parts = raw.strip().split(",")
    if len(parts) != 5:
        bad += 1
        continue
    _, uid_s, etype, _, amount_s = parts
    try:
        int(uid_s)
        amount = float(amount_s)
    except ValueError:
        bad += 1
        continue
    if etype not in VALID_TYPES:
        bad += 1
        continue
    sys.stdout.write(f"{etype}\t{amount}\n")

if bad:
    sys.stderr.write(f"reporter:counter:hw3,bad_rows,{bad}\n")
