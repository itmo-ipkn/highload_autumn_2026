import random

from locust import HttpUser, between, task

from constants import NAMES, SURNAMES


class QuickstartUser(HttpUser):
    target_url: str = "http://app:8000/api/v1/leader_board"
    wait_time = between(0.1, 3)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.names: list[str] = NAMES
        self.surnames: list[str] = SURNAMES

    @task
    def create_item(self):
        name = random.choice(self.names)
        surname = random.choice(self.surnames)
        username = f"{name} {surname}"
        payload = {
            "username": username,
            "value": random.randint(0, 100),
        }
        self.client.post(self.target_url, json=payload)
