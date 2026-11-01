from fastapi import FastAPI, HTTPException, Depends
from .models import Item, ItemCreate, ItemUpdate
from .repository import InMemoryItemRepository

app = FastAPI()

# Создаем один экземпляр репозитория на все приложение (синглтон)
_repository = InMemoryItemRepository()

# Функция-провайдер для внедрения зависимости
def get_repository() -> InMemoryItemRepository:
    return _repository

@app.post("/items", response_model=Item, status_code=201)
async def create_item(
    item_data: ItemCreate,
    repo: InMemoryItemRepository = Depends(get_repository)
):
    return await repo.create(item_data)

@app.get("/items/{item_id}", response_model=Item)
async def get_item(
    item_id: str,
    repo: InMemoryItemRepository = Depends(get_repository)
):
    item = await repo.get(item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return item

@app.put("/items/{item_id}", response_model=Item)
async def update_item(
    item_id: str,
    item_data: ItemUpdate,
    repo: InMemoryItemRepository = Depends(get_repository)
):
    updated_item = await repo.update(item_id, item_data)
    if updated_item is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return updated_item

@app.get("/health")
async def health_check():
    return {"status": "ok"}