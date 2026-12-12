import argparse
import hashlib
import json
from pathlib import Path


TYPES = ("view", "click", "add_to_cart", "purchase", "refund")


def generate(output, manifest_path, target_bytes):
    totals = {name: {"count": 0, "cents": 0} for name in TYPES}
    digest = hashlib.sha256()
    size = 0
    rows = 0
    bad_rows = 0

    temporary = output.with_suffix(".tmp")

    with temporary.open("wb", buffering=1024 * 1024) as stream:
        while size < target_bytes:
            rows += 1

            if rows % 1000 == 0:
                line = b"broken,row\n"
                bad_rows += 1
            else:
                event_type = TYPES[(rows * 17 % 100) // 20]
                cents = 0 if event_type in ("view", "click") else rows * 7919 % 100000
                line = (
                    f"{rows},{rows % 100000 + 1},{event_type},"
                    f"2026-10-{rows % 28 + 1:02d}T{rows % 24:02d}:00:00Z,"
                    f"{cents // 100}.{cents % 100:02d}\n"
                ).encode("ascii")
                totals[event_type]["count"] += 1
                totals[event_type]["cents"] += cents

            stream.write(line)
            digest.update(line)
            size += len(line)

    temporary.replace(output)
    manifest = {
        "bytes": size,
        "rows": rows,
        "valid_rows": rows - bad_rows,
        "bad_rows": bad_rows,
        "sha256": digest.hexdigest(),
        "totals": totals,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--target-bytes", type=int, default=224 * 1024 * 1024)
    args = parser.parse_args()

    generate(args.output, args.manifest, args.target_bytes)
