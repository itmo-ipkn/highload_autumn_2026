from generator.dashboard import build_dashboard


HANDLERS = [
    {"method": "POST", "path": "/items"},
    {"method": "GET", "path": "/items/{item_id}"},
    {"method": "PUT", "path": "/items/{item_id}"},
]


def test_dashboard_has_three_panels_for_every_discovered_handler() -> None:
    dashboard = build_dashboard(HANDLERS)

    rows = [panel for panel in dashboard["panels"] if panel["type"] == "row"]
    metric_panels = [panel for panel in dashboard["panels"] if panel["type"] == "timeseries"]

    assert [row["title"] for row in rows] == [
        "POST /items",
        "GET /items/{item_id}",
        "PUT /items/{item_id}",
    ]
    assert len(metric_panels) == len(HANDLERS) * 3
    assert [[panel["title"] for panel in metric_panels][index:index + 3] for index in range(0, 9, 3)] == [
        ["Latency", "RPS", "Errors"],
        ["Latency", "RPS", "Errors"],
        ["Latency", "RPS", "Errors"],
    ]


def test_dashboard_aggregates_latency_and_traffic_across_selected_instances() -> None:
    dashboard = build_dashboard(HANDLERS)
    latency = next(panel for panel in dashboard["panels"] if panel["title"] == "Latency")
    rps = next(panel for panel in dashboard["panels"] if panel["title"] == "RPS")
    errors = next(panel for panel in dashboard["panels"] if panel["title"] == "Errors")

    expressions = [target["expr"] for target in latency["targets"]]
    assert len(expressions) == 3
    assert all("histogram_quantile" in expression for expression in expressions)
    assert all("sum by (le)" in expression for expression in expressions)
    assert all('pod_id=~"${pod:regex}"' in expression for expression in expressions)
    assert all('datacenter=~"${datacenter:regex}"' in expression for expression in expressions)
    assert rps["targets"][0]["expr"].startswith("sum(rate(")
    assert "sum by (status_code)" in errors["targets"][0]["expr"]
    assert 'status_code=~"[45].."' in errors["targets"][0]["expr"]
    for metric_panel in dashboard["panels"]:
        for metric_target in metric_panel.get("targets", []):
            expression = metric_target["expr"]
            assert expression.count("(") == expression.count(")")


def test_dashboard_is_non_editable_with_multi_value_variables() -> None:
    dashboard = build_dashboard(HANDLERS)

    assert dashboard["editable"] is False
    metric_panels = [panel for panel in dashboard["panels"] if panel["type"] == "timeseries"]
    assert all(panel["datasource"]["uid"] == "prometheus" for panel in metric_panels)
    for variable in dashboard["templating"]["list"]:
        assert variable["multi"] is True
        assert variable["includeAll"] is True
        assert variable["allValue"] == ".*"
        assert variable["datasource"]["uid"] == "prometheus"


def test_generator_accepts_new_handlers_without_code_changes() -> None:
    dashboard = build_dashboard([{"method": "DELETE", "path": "/items/{item_id}"}])

    assert dashboard["panels"][0]["title"] == "DELETE /items/{item_id}"
    latency = dashboard["panels"][1]["targets"][0]["expr"]
    assert 'method="DELETE"' in latency
    assert 'route="/items/{item_id}"' in latency
