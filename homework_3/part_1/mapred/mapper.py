import csv
import sys
import typing

ERROR_COUNTER_KEY = "ERROR_COUNT"
FIELDNAMES = ["event_id", "user_id", "event_type", "produced_at", "amount"]


def reduce_stream(
    input_stream: typing.TextIO, fieldnames: list[str] = FIELDNAMES
):
    csv_reader = csv.DictReader(input_stream, fieldnames=fieldnames)

    for event_data in csv_reader:
        try:
            event_type = event_data["event_type"]
            amount = event_data["amount"]
        except Exception:
            sys.stderr.write(
                "reporter:counter:DataQuality,MalformedRecords,1\n"
            )
            continue

        print(f"{event_type}\t{amount}")


if __name__ == "__main__":
    reduce_stream(sys.stdin)
