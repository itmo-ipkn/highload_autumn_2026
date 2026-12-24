import argparse
import base64
import hashlib
import json
import os
from urllib.error import HTTPError
from urllib.request import Request, urlopen

PROMETHEUS = {"type": "prometheus", "uid": "prometheus"}


def selector(name, label):
    query = f'label_values(http_requests_total{{job="items"}}, {name})'
    return {
        "name": name,
        "label": label,
        "type": "query",
        "datasource": PROMETHEUS,
        "query": {"query": query, "refId": "StandardVariableQuery"},
        "refresh": 1,
        "multi": True,
        "includeAll": True,
        "allValue": ".*",
        "current": {"text": "All", "value": "$__all"},
    }


def route_panels(handler, row_id, y):
    labels = (
        f'job="items",method={json.dumps(handler["method"])},'
        f'route={json.dumps(handler["route"])},'
        'datacenter=~"$datacenter",pod_id=~"$pod_id"'
    )
    buckets = f"http_request_duration_seconds_bucket{{{labels}}}"
    requests = f"http_requests_total{{{labels}}}"
    errors = f'http_requests_total{{{labels},status_code=~"[45].."}}'
    latency = [
        (f"P{p}", f"histogram_quantile({p / 100}, sum by (le) (rate({buckets}[$__rate_interval])))")
        for p in (50, 95, 99)
    ]
    rps = f"sum(rate({requests}[$__rate_interval]))"
    error_rate = f"sum by (status_code) (rate({errors}[$__rate_interval]))"
    charts = [
        ("Latency", "s", latency),
        ("RPS", "reqps", [("Requests", rps)]),
        ("Errors by status", "reqps", [("{{status_code}}", error_rate)]),
    ]
    for column, (title, unit, queries) in enumerate(charts):
        yield {
            "id": row_id + column + 1,
            "type": "timeseries",
            "title": title,
            "datasource": PROMETHEUS,
            "gridPos": {"x": column * 8, "y": y + 1, "w": 8, "h": 8},
            "fieldConfig": {"defaults": {"unit": unit, "min": 0}, "overrides": []},
            "targets": [
                {"refId": ref, "expr": expr, "legendFormat": legend, "datasource": PROMETHEUS}
                for ref, (legend, expr) in zip("ABC", queries)
            ],
        }


def build_dashboard(handlers):
    if not isinstance(handlers, list) or not handlers:
        raise ValueError("Expected a non-empty list from /handlers")

    panels = []
    for index, handler in enumerate(handlers):
        row_id = len(panels) + 1
        y = index * 9
        panels.append({
            "id": row_id,
            "type": "row",
            "title": f"{handler['method']} {handler['route']}",
            "collapsed": False,
            "panels": [],
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
        })
        panels.extend(route_panels(handler, row_id, y))

    return {
        "uid": "items-api",
        "title": "Items API",
        "editable": False,
        "schemaVersion": 39,
        "refresh": "5s",
        "time": {"from": "now-15m", "to": "now"},
        "templating": {"list": [selector("datacenter", "Datacenter"), selector("pod_id", "Pod")]},
        "panels": panels,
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
