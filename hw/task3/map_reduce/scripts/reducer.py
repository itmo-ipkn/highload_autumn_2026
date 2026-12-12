#!/usr/bin/env python3
"""
Reducer для Hadoop Streaming.

Input format: event_type 	 <count> 	 <amount>
(Встроенный combiner уже агрегировал по event_type на mapper'ах)

Output format: event_type 	 <total_count> 	 <total_amount>
"""
import sys


current_type = None
current_count = 0
current_amount = 0.0


def flush():
    if current_type is not None:
        print(f"{current_type}	{current_count}	{current_amount:.2f}")


for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    parts = line.split('	')
    if len(parts) != 3:
        continue

    event_type, count_str, amount_str = parts

    count = int(count_str)
    amount = float(amount_str)

    if event_type == current_type:
        current_count += count
        current_amount += amount
    else:
        flush()
        current_type = event_type
        current_count = count
        current_amount = amount

flush()
