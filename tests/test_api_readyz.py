"""`GET /readyz`, the readiness probe of the admin API (D050).

`/healthz` says the process serves requests and never asks the backend; `/readyz`
asks `Backend.ping` and says whether the storage can be reached. Tests that take
the `backend` fixture run against the in-memory backend and Postgres.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import threading
import uuid

import anyio.to_thread
import httpx2
import pytest
from fastapi.testclient import TestClient

from taskq import Backend, InMemoryBackend, PostgresBackend
from taskq.api import create_app

TOKEN = "s3cret-Token_with.punct~+/="
AUTH = {"Authorization": f"Bearer {TOKEN}"}
SECRET_URL = "postgresql://taskq:hunter2@db.internal:5432/app"


class _Unreachable(InMemoryBackend):
    """`ping` fails as it does when the database is down, with a secret in the message."""

    def ping(self) -> None:
        raise ConnectionError(f"could not connect to {SECRET_URL}")


class _CountingPings(InMemoryBackend):
    def __init__(self) -> None:
        super().__init__()
        self.pings = 0

    def ping(self) -> None:
        self.pings += 1


def test_readyz_says_ready_when_the_backend_can_be_reached(backend: Backend) -> None:
    with TestClient(create_app(backend, allow_unauthenticated=True)) as client:
        response = client.get("/readyz")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {"status": "ready"}


def test_readyz_asks_the_backend_on_every_request() -> None:
    backend = _CountingPings()
    with TestClient(create_app(backend, allow_unauthenticated=True)) as client:
        for _ in range(3):
            assert client.get("/readyz").status_code == 200
        assert client.get("/healthz").status_code == 200
    assert backend.pings == 3  # /healthz asked nothing


def test_readyz_is_503_without_the_exceptions_text_when_the_backend_is_unreachable() -> None:
    with TestClient(create_app(_Unreachable(), allow_unauthenticated=True)) as client:
        response = client.get("/readyz")
    assert response.status_code == 503
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {"status": "unavailable"}
    assert "hunter2" not in response.text and "db.internal" not in response.text


def test_the_cause_of_an_unavailable_answer_goes_to_the_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with (
        caplog.at_level(logging.WARNING, logger="taskq.api"),
        TestClient(create_app(_Unreachable(), allow_unauthenticated=True)) as client,
    ):
        client.get("/readyz")
    (record,) = [r for r in caplog.records if r.name == "taskq.api"]
    assert record.levelno == logging.WARNING
    assert record.exc_info is not None and "db.internal" in str(record.exc_info[1])


def test_readyz_recovers_when_the_backend_does() -> None:
    class Flaky(InMemoryBackend):
        up = False

        def ping(self) -> None:
            if not self.up:
                raise ConnectionError("down")

    backend = Flaky()
    with TestClient(create_app(backend, allow_unauthenticated=True)) as client:
        assert client.get("/readyz").status_code == 503
        backend.up = True
        assert client.get("/readyz").status_code == 200


def test_healthz_stays_200_while_readyz_is_503() -> None:
    with TestClient(create_app(_Unreachable(), allow_unauthenticated=True)) as client:
        assert client.get("/readyz").status_code == 503
        health = client.get("/healthz")
    assert (health.status_code, health.json()) == (200, {"status": "ok"})


def test_healthz_answers_while_every_worker_thread_is_stuck_in_a_ping() -> None:
    """A hung database must not take the liveness probe down, even through the readiness one."""
    entered, release = threading.Event(), threading.Event()

    class Hanging(InMemoryBackend):
        def ping(self) -> None:
            entered.set()
            release.wait(10)  # bounded, so a failing run cannot hang the suite
            raise ConnectionError("timed out")

    async def scenario() -> tuple[int, int]:
        # One worker thread, which the stuck ping takes. The limiter belongs to this
        # event loop, so other tests are unaffected.
        anyio.to_thread.current_default_thread_limiter().total_tokens = 1
        transport = httpx2.ASGITransport(app=create_app(Hanging(), allow_unauthenticated=True))
        async with httpx2.AsyncClient(transport=transport, base_url="http://test") as client:
            stuck = asyncio.create_task(client.get("/readyz"))
            try:
                assert await asyncio.to_thread(entered.wait, 5)
                health = await asyncio.wait_for(client.get("/healthz"), 5)
            finally:
                release.set()
            ready = await stuck
        return health.status_code, ready.status_code

    assert asyncio.run(scenario()) == (200, 503)


def test_the_ping_runs_off_the_event_loop() -> None:
    on_event_loop: list[bool] = []

    class Probe(InMemoryBackend):
        def ping(self) -> None:
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                on_event_loop.append(False)
            else:
                on_event_loop.append(True)

    with TestClient(create_app(Probe(), allow_unauthenticated=True)) as client:
        client.get("/readyz")
    assert on_event_loop == [False]


def test_readyz_needs_the_token_and_a_refused_request_pings_nothing() -> None:
    backend = _CountingPings()
    with TestClient(create_app(backend, token=TOKEN)) as client:
        assert client.get("/readyz").status_code == 401
        assert client.get("/readyz", headers={"Authorization": "Bearer wrong"}).status_code == 401
        assert backend.pings == 0
        response = client.get("/readyz", headers=AUTH)
        assert (response.status_code, response.json()) == (200, {"status": "ready"})
        assert client.get("/healthz").status_code == 200  # still open
    assert backend.pings == 1


def test_an_unavailable_answer_also_needs_the_token() -> None:
    """Whether the database is down is not told to a caller without the token."""
    with TestClient(create_app(_Unreachable(), token=TOKEN)) as client:
        assert client.get("/readyz").status_code == 401
        assert client.get("/readyz", headers=AUTH).status_code == 503


def test_only_get_is_allowed() -> None:
    with TestClient(create_app(InMemoryBackend(), allow_unauthenticated=True)) as client:
        for method in ("POST", "PUT", "DELETE", "PATCH"):
            assert client.request(method, "/readyz").status_code == 405
        assert client.get(f"/readyz/{uuid.uuid4()}").status_code == 404


def test_the_schema_lists_the_503() -> None:
    with TestClient(create_app(InMemoryBackend(), allow_unauthenticated=True)) as client:
        schema = client.get("/openapi.json").json()
    assert set(schema["paths"]["/readyz"]["get"]["responses"]) >= {"200", "503"}


def test_a_postgres_backend_that_cannot_connect_makes_readyz_503_and_healthz_200() -> None:
    """End to end with the real backend: nothing listens on the port, no database is needed."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    backend = PostgresBackend(f"postgresql://taskq:hunter2@127.0.0.1:{port}/app")
    with TestClient(create_app(backend, allow_unauthenticated=True)) as client:
        ready = client.get("/readyz")
        health = client.get("/healthz")
    assert (ready.status_code, ready.json()) == (503, {"status": "unavailable"})
    assert "hunter2" not in ready.text and str(port) not in ready.text
    assert health.status_code == 200
