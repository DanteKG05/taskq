"""The admin HTTP API (`taskq.api`), through FastAPI's test client.

Tests that take the `backend` fixture run against the in-memory backend and
Postgres; the rest need no database.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys
import uuid
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from taskq import Backend, InMemoryBackend, Job
from taskq.api import create_app
from taskq.job import job_to_dict


@pytest.fixture
def memory_client() -> Iterator[TestClient]:
    with TestClient(create_app(InMemoryBackend())) as client:
        yield client


class _UnreachableBackend(InMemoryBackend):
    """Every `get` fails, as when the database is down."""

    def get(self, job_id: uuid.UUID) -> Job | None:
        raise ConnectionError("could not connect to postgresql://taskq:hunter2@db")


def test_healthz_answers_without_asking_the_backend() -> None:
    with TestClient(create_app(_UnreachableBackend())) as client:
        response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_get_job_returns_job_to_dict(backend: Backend) -> None:
    job = backend.enqueue(
        Job(
            task="send_email",
            payload={"to": "é@example.com", "n": [1, 2.5, None, True, {"deep": {}}]},
            queue="mail",
            max_attempts=5,
            idempotency_key="welcome:42",
            priority=-3,
        )
    )
    with TestClient(create_app(backend)) as client:
        response = client.get(f"/jobs/{job.id}")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    stored = backend.get(job.id)
    assert stored is not None
    assert response.json() == job_to_dict(stored)
    assert response.json()["payload"] == job.payload


def test_get_job_shows_the_state_a_worker_left(backend: Backend) -> None:
    """A claimed job has its claim; a failed one its error. Read afresh per request."""
    job = backend.enqueue(Job(task="t", max_attempts=1))
    with TestClient(create_app(backend)) as client:
        claimed = backend.claim()
        assert claimed is not None
        running = client.get(f"/jobs/{job.id}").json()
        assert running == job_to_dict(claimed)
        assert running["claim_id"] == str(claimed.claim_id)

        backend.fail(claimed, "boom")
        dead = client.get(f"/jobs/{job.id}").json()
    assert (dead["status"], dead["last_error"], dead["claim_id"]) == ("dead", "boom", None)


def test_unknown_job_is_404_with_a_json_error(backend: Backend) -> None:
    missing = uuid.uuid4()
    with TestClient(create_app(backend)) as client:
        response = client.get(f"/jobs/{missing}")
    assert response.status_code == 404
    assert response.json() == {"detail": f"no job {missing}"}


@pytest.mark.parametrize("job_id", ["42", "not-a-uuid", str(uuid.uuid4())[:-1]])
def test_malformed_job_id_is_422_and_never_reaches_the_backend(job_id: str) -> None:
    with TestClient(create_app(_UnreachableBackend())) as client:
        response = client.get(f"/jobs/{job_id}")
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["path", "job_id"]


def test_backend_failure_is_a_500_that_does_not_leak_the_error() -> None:
    app = create_app(_UnreachableBackend())
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get(f"/jobs/{uuid.uuid4()}")
    assert response.status_code == 500
    assert "hunter2" not in response.text


def test_backend_is_called_off_the_event_loop() -> None:
    """A blocking `get` on the event loop would stall every other request."""
    on_event_loop: list[bool] = []

    class Probe(InMemoryBackend):
        def get(self, job_id: uuid.UUID) -> Job | None:
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                on_event_loop.append(False)
            else:
                on_event_loop.append(True)
            return None

    with TestClient(create_app(Probe())) as client:
        client.get(f"/jobs/{uuid.uuid4()}")
    assert on_event_loop == [False]


def test_the_api_is_read_only(memory_client: TestClient) -> None:
    paths = memory_client.get("/openapi.json").json()["paths"]
    assert {path: sorted(operations) for path, operations in paths.items()} == {
        "/healthz": ["get"],
        "/jobs/{job_id}": ["get"],
    }
    assert memory_client.delete(f"/jobs/{uuid.uuid4()}").status_code == 405


@pytest.mark.parametrize("path", ["/docs", "/redoc"])
def test_interactive_docs_pages_are_off(memory_client: TestClient, path: str) -> None:
    assert memory_client.get(path).status_code == 404


def test_importing_taskq_does_not_import_the_web_framework() -> None:
    # A fresh interpreter: this one has already imported FastAPI.
    code = (
        "import sys, taskq, taskq.cli, taskq.migrate\n"
        "print(sorted({'fastapi', 'starlette', 'pydantic'} & set(sys.modules)))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True, timeout=60
    )
    assert result.stdout.strip() == "[]"
