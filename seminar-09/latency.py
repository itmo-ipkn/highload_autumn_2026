"""Measure HTTP round trips and waiting for a worker slot on localhost."""

from collections import namedtuple
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import math
import threading
import time


Trace = namedtuple("Trace", "request_id delivery status total_ns wait_ns handler_ns")
SLOW_NS = 300_000_000


class TimedQuote(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def do_GET(self):
        delivery = self.path.rsplit("/", 1)[-1]
        if self.path not in ("/quote/pickup", "/quote/courier"):
            self.send_error(404)
            return
        slot = self.server.slots[delivery]
        entered = time.perf_counter_ns()
        self.server.arrived.set()
        with slot:
            started = time.perf_counter_ns()
            time.sleep(0.002)
            body = b'{"price":100}'
            finished = time.perf_counter_ns()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Request-ID", self.headers["X-Request-ID"])
        self.send_header("X-Wait-Ns", str(started - entered))
        self.send_header("X-Handler-Ns", str(finished - started))
        self.end_headers()
        self.wfile.write(body)


def background_job(slot, held, arrived):
    with slot:
        held.set()
        # Start the 400 ms hold once the foreground request has reached the gate.
        if arrived.wait(timeout=5):
            time.sleep(0.400)


def request(client, delivery, request_id):
    started = time.perf_counter_ns()
    client.request("GET", "/quote/" + delivery, headers={"X-Request-ID": request_id})
    reply = client.getresponse()
    body = reply.read()
    total_ns = time.perf_counter_ns() - started
    if reply.getheader("X-Request-ID") != request_id or body != b'{"price":100}':
        raise RuntimeError("Unexpected quote response")
    return Trace(request_id, delivery, reply.status, total_ns,
                 int(reply.getheader("X-Wait-Ns")), int(reply.getheader("X-Handler-Ns")))


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[math.ceil(fraction * len(ordered)) - 1] / 1_000_000


def report(rows):
    for scope in ("all", "courier", "pickup"):
        sample = rows if scope == "all" else [row for row in rows if row.delivery == scope]
        total = [row.total_ns for row in sample]
        handler = [row.handler_ns for row in sample]
        good = sum(row.status == 200 for row in sample)
        slow = sum(value > SLOW_NS for value in total)
        print(f"scope={scope} n={len(sample)} http200={good} "
              f"endpoint_p50_ms={percentile(total, .50):.1f} "
              f"endpoint_p99_ms={percentile(total, .99):.1f} "
              f"handler_p99_ms={percentile(handler, .99):.1f} "
              f"slow_gt300={slow} slow_pct={100*slow/len(sample):.1f}")
    row = next(item for item in rows if item.request_id == "pickup-025")
    other_ns = row.total_ns - row.wait_ns - row.handler_ns
    print(f"trace={row.request_id} status={row.status} total_ms={row.total_ns/1e6:.1f} "
          f"wait_ms={row.wait_ns/1e6:.1f} handler_ms={row.handler_ns/1e6:.1f} "
          f"other_ms={other_ns/1e6:.1f}")


def latency(phase):
    rows = []
    with ThreadingHTTPServer(("127.0.0.1", 0), TimedQuote) as server:
        server.slots = {"courier": threading.Lock(), "pickup": threading.Lock()}
        server.arrived = threading.Event()
        background_slot = server.slots["pickup"] if phase == "during" else threading.Lock()
        serving = threading.Thread(target=server.serve_forever)
        serving.start()
        client = HTTPConnection(*server.server_address, timeout=5)
        try:
            for number in range(1, 101):
                for delivery in ("courier", "pickup"):
                    job = None
                    if delivery == "pickup" and number % 25 == 0:
                        held = threading.Event()
                        server.arrived.clear()
                        job = threading.Thread(target=background_job,
                                               args=(background_slot, held, server.arrived))
                        job.start()
                        held.wait()
                    try:
                        rows.append(request(client, delivery, f"{delivery}-{number:03d}"))
                    finally:
                        if job is not None:
                            server.arrived.set()
                            job.join()
        finally:
            client.close()
            server.shutdown()
            serving.join()
    report(rows)
