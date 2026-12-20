import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    monkeypatch.delenv("SIMULATED_500_RATE", raising=False)
    with TestClient(create_app()) as test_client:
        yield test_client


def create_item(client: TestClient, name: str = "first") -> dict:
    response = client.post("/items", json={"name": name})
    assert response.status_code == 201
    return response.json()


def test_create_and_get_item(client: TestClient) -> None:
    created = create_item(client)

    response = client.get(f"/items/{created['id']}")

    assert response.status_code == 200
    assert response.json() == created


def test_update_item(client: TestClient) -> None:
    created = create_item(client)

    response = client.put(f"/items/{created['id']}", json={"name": "updated"})

    assert response.status_code == 200
    assert response.json() == {"id": created["id"], "name": "updated"}
    assert client.get(f"/items/{created['id']}").json() == response.json()


@pytest.mark.parametrize("method", ["get", "put"])
def test_missing_item_returns_404(client: TestClient, method: str) -> None:
    kwargs = {"json": {"name": "updated"}} if method == "put" else {}

    response = getattr(client, method)("/items/missing", **kwargs)

    assert response.status_code == 404


def test_invalid_item_returns_422(client: TestClient) -> None:
    response = client.post("/items", json={"name": ""})

    assert response.status_code == 422


def test_health(client: TestClient) -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
