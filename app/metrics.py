import os
from time import perf_counter

from fastapi import Request
from fastapi.routing import APIRoute
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

LABELS = ("pod_id", "datacenter", "method", "route")
SERVICE_PATHS = {"/health", "/metrics", "/handlers"}

requests_total = Counter(
    "http_requests_total",
    "HTTP requests by response status code.",
    (*LABELS, "status_code"),
)
request_duration = Histogram(
    "http_request_duration_seconds",
    "Time spent handling HTTP requests in seconds.",
    LABELS,
    buckets=(0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01,
             0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)


class MetricsMiddleware:
    def __init__(self, app: ASGIApp):
        self.app = app
        self.pod_id = os.getenv("POD_ID", "1")
        self.datacenter = os.getenv("DATACENTER", "dc1")

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http" or scope["path"] in SERVICE_PATHS:
            await self.app(scope, receive, send)
            return

        started = perf_counter()
        status_code = 500

        async def capture_status(message: Message):
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, capture_status)
        finally:
            elapsed = perf_counter() - started
            route = scope.get("route")
            method = scope["method"]
            if route and method in route.methods and route.path not in SERVICE_PATHS:
                labels = (self.pod_id, self.datacenter, method, route.path)
                requests_total.labels(*labels, str(status_code)).inc()
                request_duration.labels(*labels).observe(elapsed)


def metrics() -> Response:
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


async def handlers(request: Request) -> list[dict[str, str]]:
    return [
        {"method": method, "route": route.path}
        for route in request.app.routes
        if isinstance(route, APIRoute) and route.path not in SERVICE_PATHS
        for method in sorted(route.methods)
    ]
