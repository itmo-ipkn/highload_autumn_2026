from itertools import count

from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, ConfigDict, Field

from metrics import MetricsMiddleware, handlers, metrics


app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(MetricsMiddleware)
app.add_api_route("/metrics", metrics, methods=["GET"])
app.add_api_route("/handlers", handlers, methods=["GET"])


class ItemData(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    name: str = Field(min_length=1, max_length=200)


class Item(ItemData):
    id: int


items: dict[int, Item] = {}
item_ids = count(1)


@app.post("/items", status_code=status.HTTP_201_CREATED)
async def create_item(data: ItemData) -> Item:
    item = Item(id=next(item_ids), name=data.name)
    items[item.id] = item
    return item


@app.get("/items/{id}")
async def get_item(id: int) -> Item:
    if id not in items:
        raise HTTPException(status_code=404, detail="Item not found")
    return items[id]


@app.put("/items/{id}")
async def update_item(id: int, data: ItemData) -> Item:
    if id not in items:
        raise HTTPException(status_code=404, detail="Item not found")
    items[id] = Item(id=id, name=data.name)
    return items[id]


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
