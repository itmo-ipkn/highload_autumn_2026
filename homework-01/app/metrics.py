import os
import time
from collections.abc import Awaitable, Callable

from fastapi import FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest

SERVICE_ROUTES = {"/health", "/metrics", "/handlers"}


def instrument_app(app: FastAPI) -> None:
    registry = CollectorRegistry()
    pod_id = os.getenv("POD_ID", "local")
    datacenter = os.getenv("DATACENTER", "local")
    common_labels = ["pod_id", "datacenter", "method", "route"]
    duration = Histogram(
        "http_request_duration_seconds",
        "HTTP request latency in seconds",
        common_labels,
        registry=registry,
    )
    requests_total = Counter(
        "http_requests_total",
        "Total HTTP requests",
        [*common_labels, "status_code"],
        registry=registry,
    )

    @app.middleware("http")
    async def observe_requests(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        if request.url.path in SERVICE_ROUTES:
            return await call_next(request)

        started_at = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
        finally:
            route = request.scope.get("route")
            if route is not None:
                labels = {
                    "pod_id": pod_id,
                    "datacenter": datacenter,
                    "method": request.method,
                    "route": route.path,
                }
                duration.labels(**labels).observe(time.perf_counter() - started_at)
                requests_total.labels(**labels, status_code=str(status_code)).inc()
        return response

    @app.get("/metrics", include_in_schema=False)
    def metrics() -> Response:
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)
