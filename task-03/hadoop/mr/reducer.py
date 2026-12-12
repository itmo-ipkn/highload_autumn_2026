import sys

current_type = None
count = 0
total_amount = 0.0

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")

    if len(parts) != 3:
        continue

    etype, c, amt = parts[0], parts[1], parts[2]

    if current_type is None:
        current_type = etype

    if etype != current_type:
        print(f"{current_type}\t{count}\t{total_amount}")
        current_type, count, total_amount = etype, 0, 0.0

    count += int(c)
    total_amount += float(amt)

if current_type is not None:
    print(f"{current_type}\t{count}\t{total_amount}")