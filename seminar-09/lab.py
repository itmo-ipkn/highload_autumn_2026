"""Operations seminar. Independent experiments using the Python standard library."""

import argparse
import csv
from collections import Counter
from contextlib import closing, nullcontext
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import sqlite3
import threading
from urllib.parse import parse_qs, urlsplit


def alert(history):
    # One row per minute, in chronological order: (eligible requests, bad requests).
    rows = [(1000, 0)] * 30 + [(1000, 40)] * 30
    if history == "after":
        rows = (rows + [(1000, 0)] * 5)[-60:]
    if history == "spike":
        rows = [(1000, 0)] * 55 + [(1000, 40)] * 5
    decisions = []
    for window in (60, 5):
        sample = rows[-window:]
        total = sum(row[0] for row in sample)
        bad = sum(row[1] for row in sample)
        burn = (bad / total) / 0.001
        print(f"window_min={window} total={total} bad={bad} burn={burn:.2f}")
        decisions.append(burn > 14.4)
    print(f"page={str(all(decisions)).lower()} threshold=14.4")


class Quote(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def do_GET(self):
        target = urlsplit(self.path)
        if target.path != "/quote":
            self.send_error(404)
            return
        mode = parse_qs(target.query).get("delivery", [""])[0]
        if mode not in ("pickup", "courier"):
            self.send_error(400)
            return
        broken = self.server.release == "v2" or self.server.fault == "shared"
        status = 503 if broken and mode == "pickup" else 200
        body = b'{"error":"tariff unavailable"}' if status == 503 else b'{"price":100}'
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Release", self.server.release)
        self.end_headers()
        self.wfile.write(body)


def canary(share, fault, log_file):
    servers = []
    clients = {}
    counts = Counter()
    try:
        for version in ("v1", "v2"):
            server = ThreadingHTTPServer(("127.0.0.1", 0), Quote)
            server.release = version
            server.fault = fault
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            servers.append((server, thread))
            clients[version] = HTTPConnection(*server.server_address, timeout=5)
        with (open(log_file, "x", newline="", encoding="utf-8") if log_file else nullcontext()) as stream:
            writer = csv.writer(stream, lineterminator="\n") if stream is not None else None
            if writer is not None:
                writer.writerow(("request", "release", "delivery", "status"))
            for group in range(10):
                # Each block has exactly the same mix on both versions.
                for slot in range(100):
                    version = "v2" if slot < share else "v1"
                    delivery = "pickup" if slot % 5 == 0 else "courier"
                    client = clients[version]
                    client.request("GET", "/quote?delivery=" + delivery)
                    reply = client.getresponse()
                    observed = reply.getheader("X-Release")
                    reply.read()
                    if observed != version or reply.status not in (200, 503):
                        raise RuntimeError("Unexpected HTTP response")
                    counts[observed, delivery, reply.status] += 1
                    if writer is not None:
                        writer.writerow((group * 100 + slot, observed, delivery, reply.status))
        for version in ("v1", "v2"):
            for delivery in ("courier", "pickup"):
                ok = counts[version, delivery, 200]
                bad = counts[version, delivery, 503]
                if ok + bad:
                    print(f"release={version} delivery={delivery} n={ok+bad} http503={bad}")
        bad = sum(n for (_, _, status), n in counts.items() if status == 503)
        total = sum(counts.values())
        print(f"requests={total} http503={bad} error_pct={100*bad/total:.1f}")
    finally:
        for client in clients.values():
            client.close()
        for server, thread in servers:
            server.shutdown()
            server.server_close()
            thread.join()


def drain(capacity):
    # A tick models a minute. State changes are real transactions in an isolated DB.
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE jobs (id INTEGER PRIMARY KEY, done INTEGER DEFAULT 0)")
        def enqueue(count):
            db.executemany("INSERT INTO jobs DEFAULT VALUES", [()] * count)
        with db:
            enqueue(120)
        print("start pending=120")
        for minute in range(1, 5):
            with db:
                enqueue(60)
                changed = db.execute(
                    "UPDATE jobs SET done=1 WHERE id IN "
                    "(SELECT id FROM jobs WHERE done=0 ORDER BY id LIMIT ?)", (capacity,)
                ).rowcount
            total, done = db.execute("SELECT COUNT(*), SUM(done) FROM jobs").fetchone()
            print(f"minute={minute} new=60 done={changed} pending={total-done}")
        print(f"accepted={total} completed={done} pending={total-done}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    windows = commands.add_parser("alert")
    windows.add_argument("history", choices=("during", "after", "spike"))
    versions = commands.add_parser("canary")
    versions.add_argument("--share", type=int, choices=(0, 5, 20, 100), default=20)
    versions.add_argument("--fault", choices=("release", "shared"), default="release")
    versions.add_argument("--log", metavar="CSV", help="save individual HTTP outcomes to a new file")
    jobs = commands.add_parser("drain")
    jobs.add_argument("--capacity", type=int, choices=(45, 60, 90, 120), default=90)
    timings = commands.add_parser("latency")
    timings.add_argument("phase", choices=("during", "isolated"))
    args = parser.parse_args()
    if args.command == "alert":
        alert(args.history)
    elif args.command == "canary":
        canary(args.share, args.fault, args.log)
    elif args.command == "drain":
        drain(args.capacity)
    else:
        from latency import latency
        latency(args.phase)


if __name__ == "__main__":
    main()
