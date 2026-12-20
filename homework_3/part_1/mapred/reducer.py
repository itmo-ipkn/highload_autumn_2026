import sys

current_key: str | None = None
current_count: int = 0
event_type: str = "SANTINEL_EVENT_TYPE"

for line in sys.stdin:
    line = line.strip()

    event_type, amount = line.split("\t", 1)

    try:
        amount = int(amount)
    except ValueError:
        sys.stderr.write("reporter:counter:DataQuality,MalformedRecords,1\n")
        continue

    if event_type == current_key:
        current_count += amount
    else:
        if current_key:
            print(f"{current_key}\t{current_count}")

        current_key = event_type
        current_count = amount

if current_key == event_type:
    print(f"{current_key}\t{current_count}")
