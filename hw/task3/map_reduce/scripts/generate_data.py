#!/usr/bin/env python3
"""
Генерация CSV-файла с событиями для Hadoop.
Поля: event_id, user_id, type, produced_at, amount
Размер: ~447 МБ при 8 601 600 строках (в среднем ~54 байта на строку).
"""
import os
import random
import string
import csv
import sys
import time


def random_user_id():
    return random.randint(1, 100000)


def random_type():
    """Неравномерное распределение типов событий: view > click > add_to_cart > purchase > refund"""
    return random.choices(
        ['view', 'click', 'add_to_cart', 'purchase', 'refund'],
        weights=[60, 20, 10, 8, 2],
        k=1
    )[0]


def random_amount(event_type):
    """Для view и click = 0, для purchase/refund — логнормальное распределение"""
    if event_type in ('view', 'click'):
        return 0.0
    return round(random.lognormvariate(3, 1.5), 2)


def random_timestamp():
    """Случайное время в течение последних 3 месяцев"""
    now = time.time()
    three_months = 90 * 24 * 3600
    ts = now - random.randint(0, int(three_months))
    return time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts))


def random_event_id():
    return ''.join(random.choices(string.ascii_uppercase + string.digits, k=16))


if __name__ == '__main__':
    # 8 601 600 строк * ~54 байта ≈ 468 734 520 байт ≈ 447 МиБ
    target_rows = 8_601_600
    target_mb = round(target_rows * 54 / 1024 / 1024)  # ~443 MiB (для информационного вывода)

    output_file = sys.argv[1] if len(sys.argv) > 1 else './data/events.csv'

    print(f"Generating ~{target_mb} MiB ({target_rows:,} rows) to {output_file}...")

    tmp_file = output_file + '.tmp'
    with open(tmp_file, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['event_id', 'user_id', 'type', 'produced_at', 'amount'])

        for i in range(target_rows):
            event_type = random_type()
            writer.writerow([
                random_event_id(),
                random_user_id(),
                event_type,
                random_timestamp(),
                random_amount(event_type)
            ])

            if (i + 1) % 100000 == 0:
                print(f"  Written {i + 1:,} rows...")

    os.replace(tmp_file, output_file)
    print("Done!")
