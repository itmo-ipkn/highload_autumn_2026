import argparse
import os
import sys
from collections import defaultdict

import psycopg2

DEFAULT_DEDUP_ID = "global"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Verify sink vs DLT: seq gaps, dedup skips, out-of-order writes.",
    )
    p.add_argument(
        "--database-url",
        default=os.environ.get("DATABASE_URL"),
        help="Postgres URL (default: env DATABASE_URL)",
    )
    p.add_argument(
        "--exit-on-gaps",
        action="store_true",
        help="Exit with code 1 if any seq gap is found",
    )
    return p.parse_args()


def fetch_dedup_count(conn) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count FROM dedup_stats WHERE id = %s",
            (DEFAULT_DEDUP_ID,),
        )
        row = cur.fetchone()
    return 0 if row is None else int(row[0])


def fetch_seq_by_user(conn) -> dict[str, set[int]]:
    seen = defaultdict(set)

    with conn.cursor() as cur:
        cur.execute("SELECT user_id, seq FROM sink")
        for user_id, seq in cur.fetchall():
            seen[user_id].add(int(seq))

        cur.execute(
            """
            SELECT
                user_id,
                seq,
                raw->>'user_id' AS raw_user_id,
                (raw->>'seq')::int AS raw_seq
            FROM dlt
            """
        )
        for user_id, seq, raw_user_id, raw_seq in cur.fetchall():
            uid = user_id
            if uid == "unknown" and raw_user_id:
                uid = raw_user_id
            s = int(seq) if seq is not None else raw_seq
            if uid and s is not None:
                seen[uid].add(int(s))

    return seen


def find_gaps(seen):
    gaps = []
    for user_id in sorted(seen):
        seqs = seen[user_id]
        if not seqs:
            continue
        max_seq = max(seqs)
        for s in range(1, max_seq + 1):
            if s not in seqs:
                gaps.append((user_id, s))
    return gaps


def count_wrong_order(conn) -> tuple[int, list[tuple[str, int, int]]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT user_id, seq, written_at, event_id::text
            FROM sink
            ORDER BY user_id, written_at, event_id
            """
        )
        rows = cur.fetchall()

    inversions = 0
    examples = []
    prev_written = {}

    for user_id, seq, _written_at, _event_id in rows:
        seq = int(seq)
        prev = prev_written.get(user_id)
        if prev is not None and seq < prev:
            inversions += 1
            if len(examples) < 10:
                examples.append((user_id, prev, seq))
        prev_written[user_id] = seq

    return inversions, examples


def main() -> int:
    args = parse_args()
    if not args.database_url:
        print("error: set DATABASE_URL or pass --database-url", file=sys.stderr)
        return 2

    conn = psycopg2.connect(args.database_url)
    try:
        dedup_count = fetch_dedup_count(conn)
        seen = fetch_seq_by_user(conn)
        gaps = find_gaps(seen)
        wrong_order, examples = count_wrong_order(conn)
    finally:
        conn.close()

    print(f"Users tracked: {len(seen)}")
    print(f"Secondary sends skipped (deduplication): {dedup_count}")
    print(f"Out-of-order sink writes (smaller seq after larger): {wrong_order}\n")

    print("Seq gaps (missing from both sink and dlt):")
    if not gaps:
        print("none")
    else:
        for user_id, seq in gaps[:50]:
            print(f"  user_id={user_id} missing seq={seq}")
        if len(gaps) > 50:
            print(f"  ... and {len(gaps) - 50} more")

    if wrong_order and examples:
        print("\n--- sample out-of-order (previous written seq -> current) ---")
        for user_id, prev_seq, seq in examples:
            print(f"  user_id={user_id} wrote seq={seq} after seq={prev_seq}")

    print()
    if gaps:
        print(f"FAIL: {len(gaps)} seq gap(s)")
        return 1 if args.exit_on_gaps else 0

    print("OK: no seq gaps")
    return 0


if __name__ == "__main__":
    sys.exit(main())
