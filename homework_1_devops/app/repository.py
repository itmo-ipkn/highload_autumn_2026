import asyncio
import uuid
from typing import Dict, Optional
from .models import Item, ItemCreate, ItemUpdate

class InMemoryItemRepository:
    def __init__(self):
        self._items: Dict[str, Item] = {}
        self._lock = asyncio.Lock()  # Блокировка для потокобезопасности

    async def create(self, item_data: ItemCreate) -> Item:
        async with self._lock:
            item_id = str(uuid.uuid4())
            new_item = Item(id=item_id, **item_data.model_dump())
            self._items[item_id] = new_item
            return new_item

    async def get(self, item_id: str) -> Optional[Item]:
        async with self._lock:
            return self._items.get(item_id)

    async def update(self, item_id: str, item_data: ItemUpdate) -> Optional[Item]:
        async with self._lock:
            existing_item = self._items.get(item_id)
            if existing_item is None:
                return None
            
            update_dict = item_data.model_dump(exclude_unset=True)
            updated_item = existing_item.model_copy(update=update_dict)
            self._items[item_id] = updated_item
            return updated_item