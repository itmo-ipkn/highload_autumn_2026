import sys


current_type = None
total_count = 0
total_amount = 0

for line in sys.stdin:
    event_type, count, amount = line.rstrip("\n").split("\t")

    count = int(count)
    amount = int(amount)

    if current_type is not None and current_type != event_type:
        print(f"{current_type}\t{total_count}\t{total_amount}")

        total_count = 0
        total_amount = 0

    current_type = event_type
    total_count += count
    total_amount += amount

if current_type is not None:
    print(f"{current_type}\t{total_count}\t{total_amount}")