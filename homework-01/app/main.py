import os
import random
from uuid import uuid4

from fastapi import Depends, FastAPI, HTTPException, Request, status
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field

from app.metrics import instrument_app


class ItemInput(BaseModel):
    name: str = Field(min_length=1, max_length=100)


class Item(ItemInput):
    id: str


def create_app() -> FastAPI:
    app = FastAPI(title="Item Service")
    app.state.items = {}
    failure_rate = float(os.getenv("SIMULATED_500_RATE", "0"))
    if not 0 <= failure_rate <= 1:
        raise ValueError("SIMULATED_500_RATE must be between 0 and 1")

    def simulate_load_failure(request: Request) -> None:
        if request.headers.get("x-load-test") == "true" and random.random() < failure_rate:
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Simulated load-test failure",
            )

    @app.post(
        "/items",
        response_model=Item,
        status_code=status.HTTP_201_CREATED,
        dependencies=[Depends(simulate_load_failure)],
    )
    def create_item(item: ItemInput) -> Item:
        created = Item(id=str(uuid4()), name=item.name)
        app.state.items[created.id] = created
        return created

    @app.get("/items/{item_id}", response_model=Item, dependencies=[Depends(simulate_load_failure)])
    def get_item(item_id: str) -> Item:
        item = app.state.items.get(item_id)
        if item is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Item not found")
        return item

    @app.put("/items/{item_id}", response_model=Item, dependencies=[Depends(simulate_load_failure)])
    def update_item(item_id: str, item: ItemInput) -> Item:
        if item_id not in app.state.items:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Item not found")
        updated = Item(id=item_id, name=item.name)
        app.state.items[item_id] = updated
        return updated

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/handlers")
    def handlers() -> dict[str, list[dict[str, str]]]:
        discovered = [
            {"method": method, "path": route.path}
            for route in app.routes
            if isinstance(route, APIRoute) and route.path not in {"/health", "/metrics", "/handlers"}
            for method in sorted(route.methods)
        ]
        return {"handlers": sorted(discovered, key=lambda handler: (handler["path"], handler["method"]))}

    instrument_app(app)
    return app


app = create_app()
