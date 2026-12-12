import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4


def send_request(url: str) -> int:
    try:
        with urlopen(Request(url, method="POST"), timeout=10) as response:
            return response.status
    except HTTPError as error:
        with error:
            return error.code
    except (URLError, TimeoutError):
        return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Load test the FastAPI Redis rate limiter")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="API base URL")
    parser.add_argument("--requests", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=20)
    args = parser.parse_args()
    if args.requests < 1 or args.concurrency < 1:
        parser.error("--requests and --concurrency must be positive")

    client_id = uuid4().hex
    url = f"{args.url.rstrip('/')}/limited/{client_id}"
    started = perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as executor:
        counts = Counter(executor.map(send_request, (url for _ in range(args.requests))))
    seconds = perf_counter() - started

    print(f"Requests: {args.requests} | Concurrency: {args.concurrency} | Client: {client_id}")
    print(f"HTTP 200: {counts[200]} | HTTP 429: {counts[429]}")
    print(f"Elapsed: {seconds:.2f} s | Throughput: {args.requests / seconds:.1f} req/s")
    unexpected = {code: count for code, count in counts.items() if code not in (200, 429)}
    if unexpected:
        raise SystemExit(f"Unexpected statuses (0 means connection error): {unexpected}")


if __name__ == "__main__":
    main()
