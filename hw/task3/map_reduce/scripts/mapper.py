#!/usr/bin/env python3
"""
Mapper для Hadoop Streaming (Hadoop 3.3.6).

Читает CSV из stdin, валидирует строки.
Валидные строки: выдаёт event_type	1	<amount>
Битые строки: пропускаются и считаются в пользовательском счётчике.

Формат вывода:
  event_type	<count>	<amount>
"""
import sys
import csv
import io


broken_lines = 0

for line_no, line in enumerate(sys.stdin, 1):
    line = line.strip()

    # Пропускаем заголовок CSV
    if line_no == 1 and line.startswith("event_id"):
        continue

    # Пропускаем пустые строки
    if not line:
        continue

    try:
        # Парсим CSV
        reader = csv.reader(io.StringIO(line))
        parts = next(reader)

        if len(parts) != 5:
            broken_lines += 1
            continue

        event_id, user_id, event_type, produced_at, amount_str = parts

        # Валидация: user_id — целое, amount — число
        int(user_id.strip())
        float(amount_str.strip())

        event_type = event_type.strip()
        if not event_type:
            broken_lines += 1
            continue

        # Output: event_type 	 1 	 <amount>
        # Ключ для shuffle: event_type
        # Значение: 1 и amount (будут суммироваться)
        print(f"{event_type}	1	{amount_str.strip()}")

    except Exception:
        broken_lines += 1

# Hadoop Streaming перехватывает stderr и парсит формат reporter:counter:...
sys.stderr.write(f"reporter:counter:BrokenLines,count,{broken_lines}\n")
