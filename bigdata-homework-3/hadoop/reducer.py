from itertools import groupby
import sys


def main():
    records = (line.rstrip("\n").split("\t") for line in sys.stdin)
    for event_type, group in groupby(records, key=lambda record: record[0]):
        count = cents = 0
        for _, partial_count, partial_cents in group:
            count += int(partial_count)
            cents += int(partial_cents)
        print(f"{event_type}\t{count}\t{cents}")


if __name__ == "__main__":
    main()
