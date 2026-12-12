import sys
from itertools import groupby


def aggregate(source, target):
    records = (line.rstrip("\n").split("\t") for line in source)

    for event_type, group in groupby(records, key=lambda row: row[0]):
        count = 0
        cents = 0

        for _, row_count, row_cents in group:
            count += int(row_count)
            cents += int(row_cents)

        target.write(f"{event_type}\t{count}\t{cents}\n")


if __name__ == "__main__":
    aggregate(sys.stdin, sys.stdout)
