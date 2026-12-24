import argparse
import base64
import hashlib
import json
import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def build_dashboard(handlers):
    if not isinstance(handlers, list) or not handlers:
        raise ValueError("Expected a non-empty list from /handlers")

    rows = []
    for index, handler in enumerate(handlers):
        rows.append({
            "id": index + 1,
            "type": "row",
            "title": f"{handler['method']} {handler['route']}",
            "collapsed": False,
            "panels": [],
            "gridPos": {"x": 0, "y": index, "w": 24, "h": 1},
        })

    return {
        "uid": "items-api",
        "title": "Items API",
        "editable": False,
        "schemaVersion": 39,
        "refresh": "5s",
        "time": {"from": "now-15m", "to": "now"},
        "panels": rows,
    }


def dashboard_hash(dashboard):
    config = {k: v for k, v in dashboard.items() if k not in ("id", "version")}
    data = json.dumps(config, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(data.encode()).hexdigest()


def grafana_request(url, payload=None):
    user = os.environ["GF_SECURITY_ADMIN_USER"]
    password = os.environ["GF_SECURITY_ADMIN_PASSWORD"]
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    request = Request(
        url,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Authorization": f"Basic {token}", "Content-Type": "application/json"},
    )
    with urlopen(request, timeout=15) as response:
        return json.load(response)


def publish(grafana_url, dashboard):
    api = grafana_url.rstrip("/") + "/api/dashboards"
    uid = dashboard["uid"]
    try:
        current = grafana_request(f"{api}/uid/{uid}")["dashboard"]
    except HTTPError as error:
        if error.code != 404:
            raise
    else:
        if dashboard_hash(current) == dashboard_hash(dashboard):
            print(f"Dashboard {uid} unchanged, skipping publication")
            return

    result = grafana_request(f"{api}/db", {"dashboard": dashboard, "overwrite": True})
    print(f"Published dashboard to {result['url']}")


def main():
    parser = argparse.ArgumentParser(description="Generate a Grafana dashboard from REST routes")
    parser.add_argument("--app-url", default="http://app:8000")
    parser.add_argument("--grafana-url", default="http://grafana:3000")
    args = parser.parse_args()

    with urlopen(args.app_url.rstrip("/") + "/handlers", timeout=10) as response:
        handlers = json.load(response)
    publish(args.grafana_url, build_dashboard(handlers))


if __name__ == "__main__":
    main()
