import base64
import json
import os
import time
from collections.abc import Callable
from typing import Any
from urllib.error import URLError
from urllib.request import Request, urlopen

from generator.dashboard import build_dashboard


def request_json(request: Request | str) -> Any:
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def retry(operation: Callable[[], Any]) -> Any:
    for attempt in range(1, 31):
        try:
            return operation()
        except (URLError, TimeoutError, ValueError) as error:
            if attempt == 30:
                raise
            print(f"Attempt {attempt}/30 failed: {error}", flush=True)
            time.sleep(2)


def discovered_handlers(app_url: str) -> list[dict[str, str]]:
    payload = retry(lambda: request_json(f"{app_url.rstrip('/')}/handlers"))
    handlers = payload["handlers"]
    if not isinstance(handlers, list) or not handlers:
        raise ValueError("Application returned no handlers")
    for handler in handlers:
        if not isinstance(handler.get("method"), str) or not isinstance(handler.get("path"), str):
            raise ValueError("Invalid handler metadata")
    return handlers


def publish_dashboard(grafana_url: str, username: str, password: str, dashboard: dict[str, Any]) -> None:
    credentials = base64.b64encode(f"{username}:{password}".encode()).decode()
    body = json.dumps(
        {
            "dashboard": dashboard,
            "folderId": 0,
            "overwrite": True,
            "message": "Generated from application handlers",
        }
    ).encode()
    request = Request(
        f"{grafana_url.rstrip('/')}/api/dashboards/db",
        data=body,
        method="POST",
        headers={
            "Authorization": f"Basic {credentials}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    retry(lambda: request_json(request))


def main() -> None:
    password = os.getenv("GRAFANA_ADMIN_PASSWORD")
    if not password:
        raise SystemExit("GRAFANA_ADMIN_PASSWORD is required")

    app_url = os.getenv("APP_URL", "http://app-a:8000")
    grafana_url = os.getenv("GRAFANA_URL", "http://grafana:3000")
    username = os.getenv("GRAFANA_ADMIN_USER", "admin")
    dashboard = build_dashboard(discovered_handlers(app_url))
    publish_dashboard(grafana_url, username, password, dashboard)
    print(f"Dashboard published at {grafana_url}/d/{dashboard['uid']}", flush=True)


if __name__ == "__main__":
    main()
