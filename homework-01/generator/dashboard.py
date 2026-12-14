import json
from typing import Any

DATASOURCE = {"type": "prometheus", "uid": "prometheus"}


def handler_selector(handler: dict[str, str]) -> str:
    return ",".join(
        [
            f"method={json.dumps(handler['method'])}",
            f"route={json.dumps(handler['path'])}",
            'pod_id=~"${pod:regex}"',
            'datacenter=~"${datacenter:regex}"',
        ]
    )


def target(ref_id: str, expression: str, legend: str) -> dict[str, Any]:
    return {
        "refId": ref_id,
        "datasource": DATASOURCE,
        "expr": expression,
        "legendFormat": legend,
        "range": True,
    }


def panel(
    panel_id: int,
    title: str,
    column: int,
    row: int,
    unit: str,
    targets: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "id": panel_id,
        "type": "timeseries",
        "title": title,
        "datasource": DATASOURCE,
        "gridPos": {"x": column * 8, "y": row, "w": 8, "h": 8},
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "targets": targets,
    }


def variable(name: str, label: str, metric_label: str) -> dict[str, Any]:
    return {
        "name": name,
        "label": label,
        "type": "query",
        "datasource": DATASOURCE,
        "query": f"label_values(http_requests_total, {metric_label})",
        "refresh": 2,
        "multi": True,
        "includeAll": True,
        "allValue": ".*",
        "sort": 1,
        "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
    }


def build_dashboard(handlers: list[dict[str, str]]) -> dict[str, Any]:
    panels: list[dict[str, Any]] = []
    panel_id = 1

    for index, handler in enumerate(handlers):
        name = f"{handler['method']} {handler['path']}"
        row_y = index * 9
        panels.append(
            {
                "id": panel_id,
                "type": "row",
                "title": name,
                "gridPos": {"x": 0, "y": row_y, "w": 24, "h": 1},
                "collapsed": False,
                "panels": [],
            }
        )
        panel_id += 1
        selector = handler_selector(handler)

        latency_targets = [
            target(
                f"Latency{quantile}",
                f"histogram_quantile({quantile}, sum by (le) "
                f"(rate(http_request_duration_seconds_bucket{{{selector}}}[$__rate_interval])))",
                legend,
            )
            for quantile, legend in [("0.50", "p50"), ("0.95", "p95"), ("0.99", "p99")]
        ]
        rps_target = target(
            "RPS",
            f"sum(rate(http_requests_total{{{selector}}}[$__rate_interval]))",
            "RPS",
        )
        errors_target = target(
            "Errors",
            f"sum by (status_code) (rate(http_requests_total{{{selector}, "
            f'status_code=~"[45].."' + "}[$__rate_interval]))",
            "{{status_code}}",
        )

        panels.extend(
            [
                panel(panel_id, "Latency", 0, row_y + 1, "s", latency_targets),
                panel(panel_id + 1, "RPS", 1, row_y + 1, "reqps", [rps_target]),
                panel(panel_id + 2, "Errors", 2, row_y + 1, "reqps", [errors_target]),
            ]
        )
        panel_id += 3

    return {
        "uid": "item-service-handlers",
        "title": "Item Service Handlers",
        "tags": ["item-service", "generated"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 0,
        "editable": False,
        "refresh": "5s",
        "time": {"from": "now-15m", "to": "now"},
        "templating": {
            "list": [
                variable("datacenter", "Datacenter", "datacenter"),
                variable("pod", "Pod", "pod_id"),
            ]
        },
        "panels": panels,
    }
