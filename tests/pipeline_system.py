"""Shared harness for integration tests that run the API and the worker together."""

import json
from pathlib import Path

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session, sessionmaker

from pipeline.api.app import create_app
from pipeline.config import Settings
from pipeline.worker.main import run_once


class System:
    """The API and the worker sharing one database and one storage directory."""

    def __init__(self, database_url: str, store: Path) -> None:
        self.store = store
        self.app = create_app(
            Settings(database_url=database_url, storage_root=store, api_keys="key-a,key-b")
        )
        self.client = TestClient(self.app)
        self.sessions: sessionmaker[Session] = self.app.state.session_factory
        self.storage = self.app.state.storage

    def submit(
        self,
        data: bytes,
        steps: list[dict],
        key: str = "key-a",
        name: str = "in.csv",
    ) -> str:
        response = self.client.post(
            "/jobs",
            headers={"X-API-Key": key},
            data={"pipeline": json.dumps({"pipeline": steps})},
            files={"file": (name, data, "application/octet-stream")},
        )
        assert response.status_code == 202, response.text
        return response.json()["job_id"]

    def work(self) -> bool:
        return run_once(self.sessions, self.storage, worker_id="test-worker")

    def drain(self) -> int:
        count = 0
        while self.work():
            count += 1
        return count

    def job(self, job_id: str, key: str = "key-a") -> dict:
        return self.client.get(f"/jobs/{job_id}", headers={"X-API-Key": key}).json()
