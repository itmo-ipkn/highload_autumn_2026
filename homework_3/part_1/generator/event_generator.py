import csv
import enum
import random
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


class EventType(enum.Enum):
    SOLD = "sold"
    RETURNED = "returned"
    LOST = "lost"
    FOUND = "found"


@dataclass
class Event:
    event_id: uuid.UUID
    user_id: uuid.UUID
    event_type: EventType
    produced_at: datetime
    amount: int

    def as_csv_dict(self):
        return {
            "event_id": str(self.event_id),
            "user_id": str(self.user_id),
            "event_type": self.event_type.value,
            "produced_at": self.produced_at.isoformat(),
            "amount": self.amount,
        }


class EventGenerator:
    def __init__(self, event_count: int, user_count: int = 100) -> None:
        self.event_count = event_count
        self.event_types: list[EventType] = [
            EventType.FOUND,
            EventType.LOST,
            EventType.RETURNED,
            EventType.SOLD,
        ]
        self.users: list[uuid.UUID] = [uuid.uuid4() for _ in range(user_count)]
        self.max_time_gap_ms = 5000
        self.time_lower_bound = datetime(2026, 9, 1, 0, 0, tzinfo=timezone.utc)
        self.amount_range = 100

    def __iter__(self) -> Iterator[Event]:
        current_time = self.time_lower_bound

        for _ in range(self.event_count):
            timedelta_ms = random.randint(0, self.max_time_gap_ms)
            current_time += timedelta(milliseconds=timedelta_ms)

            yield Event(
                event_id=uuid.uuid4(),
                user_id=random.choice(self.users),
                event_type=random.choice(self.event_types),
                produced_at=current_time,
                amount=random.randint(0, self.amount_range),
            )


if __name__ == "__main__":
    fieldnames = ["event_id", "user_id", "event_type", "produced_at", "amount"]

    event_generator = EventGenerator(2000000, 100)

    with open('output.csv', 'w') as out_file:
        writer = csv.DictWriter(out_file, fieldnames=fieldnames)
        writer.writeheader()

        for event in event_generator:
            writer.writerow(event.as_csv_dict())
