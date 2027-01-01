"""The admin HTTP API (`taskq.api`), through FastAPI's test client.

Tests that take the `backend` fixture run against the in-memory backend and
Postgres; the rest need no database.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys
import threading
import uuid
from collections.abc import Iterator

import anyio.to_thread
import httpx2
import pytest
from fastapi.testclient import TestClient

from taskq import Backend, InMemoryBackend, Job
from taskq.api import create_app
from taskq.job import job_to_dict


@pytest.fixture
def memory_client() -> Iterator[TestClient]:
    with TestClient(create_app(InMemoryBackend(), allow_unauthenticated=True)) as client:
        yield client


class _UnreachableBackend(InMemoryBackend):
    """Every `get` fails, as when the database is down."""

    def get(self, job_id: uuid.UUID) -> Job | None:
        raise ConnectionError("could not connect to postgresql://taskq:hunter2@db")


def test_healthz_answers_without_asking_the_backend() -> None:
    with TestClient(create_app(_UnreachableBackend(), allow_unauthenticated=True)) as client:
        response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_healthz_answers_while_every_worker_thread_is_busy() -> None:
    """A hung database must not take the liveness probe down with it."""
    entered, release = threading.Event(), threading.Event()

    class Hanging(InMemoryBackend):
        def get(self, job_id: uuid.UUID) -> Job | None:
            entered.set()
            release.wait(10)  # bounded, so a failing run cannot hang the suite
            return None

    async def scenario() -> int:
        # One worker thread, which the stuck lookup takes. The limiter belongs
        # to this event loop, so other tests are unaffected.
        anyio.to_thread.current_default_thread_limiter().total_tokens = 1
        transport = httpx2.ASGITransport(app=create_app(Hanging(), allow_unauthenticated=True))
        async with httpx2.AsyncClient(transport=transport, base_url="http://test") as client:
            stuck = asyncio.create_task(client.get(f"/jobs/{uuid.uuid4()}"))
            try:
                assert await asyncio.to_thread(entered.wait, 5)
                response = await asyncio.wait_for(client.get("/healthz"), 5)
            finally:
                release.set()
                await stuck
        return response.status_code

    assert asyncio.run(scenario()) == 200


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
    with TestClient(create_app(backend, allow_unauthenticated=True)) as client:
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
    with TestClient(create_app(backend, allow_unauthenticated=True)) as client:
        claimed = backend.claim()
        assert claimed is not None
        running = client.get(f"/jobs/{job.id}").json()
        assert running == job_to_dict(claimed)
        assert running["claim_id"] == str(claimed.claim_id)

        backend.fail(claimed, "boom")
        dead = client.get(f"/jobs/{job.id}").json()
    stored = backend.get(job.id)
    assert stored is not None
    assert dead == job_to_dict(stored)
    assert (dead["status"], dead["last_error"], dead["claim_id"]) == ("dead", "boom", None)


def test_unknown_job_is_404_with_a_json_error(backend: Backend) -> None:
    missing = uuid.uuid4()
    with TestClient(create_app(backend, allow_unauthenticated=True)) as client:
        response = client.get(f"/jobs/{missing}")
    assert response.status_code == 404
    assert response.json() == {"detail": f"no job {missing}"}


@pytest.mark.parametrize("job_id", ["42", "not-a-uuid", str(uuid.uuid4())[:-1]])
def test_malformed_job_id_is_422_and_never_reaches_the_backend(job_id: str) -> None:
    with TestClient(create_app(_UnreachableBackend(), allow_unauthenticated=True)) as client:
        response = client.get(f"/jobs/{job_id}")
    assert response.status_code == 422
    error = response.json()["detail"][0]
    assert error["loc"] == ["path", "job_id"]
    assert sorted(error) == ["loc", "msg", "type"]  # not the input (D024)


def test_backend_failure_is_a_500_that_does_not_leak_the_error() -> None:
    app = create_app(_UnreachableBackend(), allow_unauthenticated=True)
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

    with TestClient(create_app(Probe(), allow_unauthenticated=True)) as client:
        client.get(f"/jobs/{uuid.uuid4()}")
    assert on_event_loop == [False]


def test_the_api_has_these_operations_and_no_others(memory_client: TestClient) -> None:
    paths = memory_client.get("/openapi.json").json()["paths"]
    assert {path: sorted(operations) for path, operations in paths.items()} == {
        "/healthz": ["get"],
        "/jobs": ["post"],
        "/jobs/dead": ["get"],
        "/jobs/dead/redrive": ["post"],
        "/jobs/{job_id}": ["get"],
        "/jobs/{job_id}/redrive": ["post"],
        "/metrics": ["get"],
        "/queues/{queue}/rate-limit": ["delete", "get", "put"],
        "/readyz": ["get"],
    }
    assert memory_client.delete(f"/jobs/{uuid.uuid4()}").status_code == 405


def test_the_schema_lists_the_404(memory_client: TestClient) -> None:
    schema = memory_client.get("/openapi.json").json()
    assert "404" in schema["paths"]["/jobs/{job_id}"]["get"]["responses"]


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
