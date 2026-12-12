import sys

def bad_record():
    sys.stderr.write("reporter:counter:CORRUPT,BAD_RECORDS,1\n")
    sys.stderr.flush()

for raw in sys.stdin:
    line = raw.rstrip("\n\r")

    if not line:
        continue

    parts = line.split(",")

    if len(parts) != 5:
        bad_record()
        continue

    event_id, _user_id, etype, _produced_at, amount_str = parts

    if event_id == "event_id":
        continue

    if not etype.strip():
        bad_record()
        continue

    try:
        amount = float(amount_str)
    except ValueError:
        bad_record()
        continue

    print(f"{etype}\t1\t{amount}")
