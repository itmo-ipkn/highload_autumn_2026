import sys
from decimal import Decimal

current_key = None
current_count = 0
current_amount = Decimal(0)

for raw_line in sys.stdin:
    key, value = raw_line.rstrip("\n").split("\t", 1)
    count, amount = value.rsplit("\t", 1)
    if current_key is not None and key != current_key:
        sys.stdout.write("%s\t%d\t%.2f\n" % (current_key, current_count, current_amount))
        current_count = 0
        current_amount = Decimal(0)
    current_key = key
    current_count += int(count)
    current_amount += Decimal(amount)

if current_key is not None:
    sys.stdout.write("%s\t%d\t%.2f\n" % (current_key, current_count, current_amount))
