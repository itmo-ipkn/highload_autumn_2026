#!/usr/bin/env python3
"""Small, repeatable contract checks. No traffic generator or PromQL here."""
import argparse
import json
from pathlib import Path
import re
import subprocess
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def require(ok, message):
    if not ok:
        raise SystemExit("FAIL  " + message)


def http(url, method="GET", body=None, status=200):
    data = None if body is None else json.dumps(body).encode()
    request = Request(url, data, {"Content-Type": "application/json"}, method=method)
    try:
        response = urlopen(request, timeout=5)
    except HTTPError as exc:
        response = exc
    except URLError as exc:
        raise SystemExit(f"FAIL  {url} — {exc.reason}")
    with response:
        require(response.status == status, f"{method} {url}: {response.status}, expected {status}")
        return response.read().decode()


def grafana(path):
    command = 'curl -fsS -u "$GF_SECURITY_ADMIN_USER:$(cat /run/local/password)" "http://127.0.0.1:3000/api/$1"'
    result = subprocess.check_output(
        ["docker", "compose", "exec", "-T", "grafana", "sh", "-ec", command, "check", path],
        cwd=Path(__file__).resolve().parents[1])
    return json.loads(result)


def check_metrics(text, port):
    """Smoke test the supplied CRUD examples without assuming student metric or label names."""
    pod, dc = {8081: ("1", "msk"), 8082: ("2", "spb")}[port]
    samples = [s for s in text.splitlines() if s and not s.startswith("#") and "/items" in s]
    if not samples:
        return ["В /metrics нет рядов с /items. Проверь сбор HTTP-метрик и пересборку приложения."]
    issues = []
    if any(re.search(r"/items/-?\d+", s) for s in samples):
        issues.append("В метках встречается конкретный ID. Проверь шаблон /items/{id}.")
    missing_buckets, missing_labels = [], []
    for method, path, error in (("GET", "/items/{id}", "404"),
                                ("POST", "/items", "400"),
                                ("PUT", "/items/{id}", "404")):
        rows = [s for s in samples if re.search(rf"\b{method}\b", s, re.I)
                and re.search(re.escape(path) + r'(?=["\s])', s)]
        route = f"{method} {path}"
        if not rows:
            issues.append(f"{route} — не нашёл метод и шаблон пути в метках.")
            continue
        bounds = {le for s in rows if '_bucket{' in s
                  for le in re.findall(r'[{,]le="([^"]+)"', s)}
        print(f"      {port}   {route} · границ гистограммы: {len(bounds)}")
        if '+Inf' not in bounds or len(bounds) < 2:
            missing_buckets.append(method)
        if not any(f'="{error}"' in s for s in rows):
            issues.append(f"{route} — не вижу отдельный код {error}.")
        if not any(f'="{pod}"' in s and f'="{dc}"' in s for s in rows):
            missing_labels.append(method)
    if missing_buckets:
        issues.append(f"{', '.join(missing_buckets)} — проверь конечные границы гистограммы и +Inf.")
    if missing_labels:
        issues.append(f"{', '.join(missing_labels)} — проверь метки пода {pod} и датацентра {dc}.")
    families = {s.partition("{")[0] for s in samples}
    service_paths = {path for s in text.splitlines() if s.partition("{")[0] in families
                     for path in ("/health", "/metrics", "/handlers") if path in s}
    if service_paths:
        issues.append("В метриках ручек есть служебные пути — " + ", ".join(sorted(service_paths)))
    return issues


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--metrics", action="store_true", help="inspect /items labels and histogram buckets on both pods")
    parser.add_argument("--dashboard", action="store_true", help="also check /handlers and dashboard structure")
    args = parser.parse_args()
    issues = []
    for port in (8081, 8082):
        url = f"http://127.0.0.1:{port}"
        http(url + "/health")
        if args.metrics:
            # A scrape finishes after its response is rendered. Check it on the next scrape.
            http(url + "/metrics")
        if args.dashboard:
            require(http(url + "/handlers").strip(), "empty /handlers")
        items = url + "/items"
        item = json.loads(http(items, "POST", {"name": "first"}, 201))
        path = f"{items}/{item['id']}"
        require(json.loads(http(path)) == item, "POST → GET")
        http(path, "PUT", {"name": "second"})
        require(json.loads(http(path))["name"] == "second", "PUT → GET")
        http(items + "/-1", status=404)
        http(items + "/-1", "PUT", {"name": "missing"}, 404)
        http(items, "POST", {"name": " "}, 400)
        if args.metrics:
            other = json.loads(http(items, "POST", {"name": "another"}, 201))
            require(other["id"] != item["id"], "expected two distinct item IDs")
            http(f"{items}/{other['id']}")
        metrics = http(url + "/metrics")
        require("# TYPE " in metrics, "Prometheus text format")
        print(f"OK    {port}   health · POST → GET → PUT → GET · 400 · 404 · /metrics")
        if args.metrics:
            issues.extend(f"{port}   {msg}" for msg in check_metrics(metrics, port))

    expected = {"http://app1:8080/metrics", "http://app2:8080/metrics"}
    for attempt in range(12):
        targets = json.loads(http("http://127.0.0.1:9090/api/v1/targets"))["data"]["activeTargets"]
        live = {t["scrapeUrl"] for t in targets if t["health"] == "up"}
        if expected <= live:
            break
        if attempt < 11:
            sleep(1)
    require(expected <= live, f"check http://127.0.0.1:9090/targets — missing {expected - live}")
    require(grafana("datasources/uid/items-prom/health")["status"] == "OK", "Grafana datasource")
    print("OK    Prometheus 2/2 · Grafana → items-prom")
    if args.metrics:
        if issues:
            raise SystemExit("\n".join("CHECK " + issue for issue in issues))
        print("OK    /items · шаблоны, бакеты, под, датацентр, 400 и 404. Проверь значения и рост счётчиков вручную.")
    if args.dashboard:
        for entry in grafana("search?type=dash-db"):
            board = grafana("dashboards/uid/" + entry["uid"])["dashboard"]
            panels = [p for p in board.get("panels", []) if p.get("type") != "row"]
            for row in board.get("panels", []):
                panels.extend(row.get("panels", []))
            selectors = [v for v in board.get("templating", {}).get("list", [])
                         if v.get("multi") and v.get("includeAll")]
            if len(panels) >= 9 and len(selectors) >= 2 and board.get("editable") is False:
                print(f"OK    {entry['title']} · {len(panels)} panels · {len(selectors)} multi/All")
                print("Проверь отдельно фильтры, данные, RPS, ошибки и добавление новой ручки.")
                return
        raise SystemExit("FAIL  expected non-editable dashboard with ≥9 panels and ≥2 multi/All selectors")


if __name__ == "__main__":
    main()
