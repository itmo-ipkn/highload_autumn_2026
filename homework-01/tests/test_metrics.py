import pytest
from fastapi.testclient import TestClient
from prometheus_client.parser import text_string_to_metric_families

from app.main import create_app


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    monkeypatch.setenv("POD_ID", "pod-test")
    monkeypatch.setenv("DATACENTER", "dc-test")
    monkeypatch.delenv("SIMULATED_500_RATE", raising=False)
    with TestClient(create_app()) as test_client:
        yield test_client


def metric_samples(client: TestClient, name: str) -> list:
    response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    for family in text_string_to_metric_families(response.text):
        if family.name == name:
            return list(family.samples)
    return []


def test_metrics_use_route_templates_and_environment_labels(client: TestClient) -> None:
    created = client.post("/items", json={"name": "first"}).json()
    client.get(f"/items/{created['id']}")

    samples = metric_samples(client, "http_requests")

    assert any(
        sample.labels == {
            "pod_id": "pod-test",
            "datacenter": "dc-test",
            "method": "GET",
            "route": "/items/{item_id}",
            "status_code": "200",
        }
        and sample.value == 1
        for sample in samples
    )
    assert created["id"] not in client.get("/metrics").text


def test_latency_is_exported_as_histogram(client: TestClient) -> None:
    client.post("/items", json={"name": "first"})

    samples = metric_samples(client, "http_request_duration_seconds")

    assert any(sample.name == "http_request_duration_seconds_bucket" for sample in samples)
    assert any(sample.name == "http_request_duration_seconds_count" for sample in samples)


def test_errors_have_exact_status_codes(client: TestClient) -> None:
    client.get("/items/missing")
    client.post("/items", json={"name": ""})

    samples = metric_samples(client, "http_requests")
    error_statuses = {
        sample.labels["status_code"]
        for sample in samples
        if sample.labels["status_code"].startswith(("4", "5"))
    }

    assert error_statuses == {"404", "422"}


def test_controlled_failures_require_load_header(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SIMULATED_500_RATE", "1")
    with TestClient(create_app()) as error_client:
        failed = error_client.post(
            "/items",
            json={"name": "failure"},
            headers={"X-Load-Test": "true"},
        )
        allowed = error_client.post("/items", json={"name": "allowed"})
        samples = metric_samples(error_client, "http_requests")

    assert failed.status_code == 500
    assert allowed.status_code == 201
    assert any(
        sample.labels["route"] == "/items" and sample.labels["status_code"] == "500"
        for sample in samples
    )


def test_unexpected_errors_are_recorded_as_500() -> None:
    app = create_app()

    @app.get("/failure")
    def failure() -> None:
        raise RuntimeError("simulated failure")

    with TestClient(app, raise_server_exceptions=False) as error_client:
        assert error_client.get("/failure").status_code == 500
        samples = metric_samples(error_client, "http_requests")

    assert any(
        sample.labels["route"] == "/failure" and sample.labels["status_code"] == "500"
        for sample in samples
    )


def test_service_routes_are_not_measured(client: TestClient) -> None:
    client.get("/health")
    client.get("/handlers")
    client.get("/metrics")

    samples = metric_samples(client, "http_requests")

    assert samples == []


def test_handlers_are_discovered_from_routes(client: TestClient) -> None:
    response = client.get("/handlers")

    assert response.status_code == 200
    assert response.json() == {
        "handlers": [
            {"method": "POST", "path": "/items"},
            {"method": "GET", "path": "/items/{item_id}"},
            {"method": "PUT", "path": "/items/{item_id}"},
        ]
    }
