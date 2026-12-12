import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

OUTPUT_FILE = Path(os.environ.get("OUTPUT_FILE", "/events/events.csv"))
TARGET_SIZE_BYTES = int(os.environ.get("TARGET_SIZE_BYTES", 256 * 1024 * 1024))
METADATA_FILE = OUTPUT_FILE.with_suffix(".meta.json")
TEMP_FILE = OUTPUT_FILE.with_suffix(".tmp")
BASE_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)


def metadata():
    return json.loads(METADATA_FILE.read_text())


if OUTPUT_FILE.exists() and METADATA_FILE.exists():
    stats = metadata()
    if stats["target_size_bytes"] == TARGET_SIZE_BYTES and stats["bytes"] == OUTPUT_FILE.stat().st_size:
        print(json.dumps(stats), flush=True)
        raise SystemExit(0)

OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
rows = 0
malformed_rows = 0
header = "event_id,user_id,type,produced_at,amount\n"
size = len(header)

with TEMP_FILE.open("w", encoding="ascii", newline="") as output:
    output.write(header)
    while size < TARGET_SIZE_BYTES:
        rows += 1
        if rows % 100_000 == 0:
            line = f"{rows},broken-row\n"
            malformed_rows += 1
        else:
            user_id = (rows * 104_729) % 100_000 + 1
            bucket = rows % 100
            if bucket < 50:
                event_type = "view"
            elif bucket < 75:
                event_type = "click"
            elif bucket < 90:
                event_type = "add_to_cart"
            elif bucket < 98:
                event_type = "purchase"
            else:
                event_type = "refund"
            produced_at = (BASE_TIME + timedelta(seconds=(rows * 37) % 7_776_000)).isoformat().replace("+00:00", "Z")
            amount = "0.00" if event_type in {"view", "click"} else f"{((rows * 7_919) % 50_000 + (rows % 97) ** 2) / 100:.2f}"
            line = f"{rows},{user_id},{event_type},{produced_at},{amount}\n"
        output.write(line)
        size += len(line)
        if rows % 500_000 == 0:
            print(f"rows={rows} bytes={size}", flush=True)

os.replace(TEMP_FILE, OUTPUT_FILE)
stats = {
    "rows": rows,
    "valid_rows": rows - malformed_rows,
    "malformed_rows": malformed_rows,
    "bytes": size,
    "target_size_bytes": TARGET_SIZE_BYTES,
}
TEMP_METADATA_FILE = METADATA_FILE.with_suffix(".tmp")
TEMP_METADATA_FILE.write_text(json.dumps(stats, indent=2) + "\n")
os.replace(TEMP_METADATA_FILE, METADATA_FILE)
print(json.dumps(stats), flush=True)
