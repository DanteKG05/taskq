"""Bearer-token authentication of the admin HTTP API (DECISIONS.md D023)."""

from __future__ import annotations

import hashlib
import hmac
import logging
import re
import uuid
from datetime import datetime

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from starlette.routing import Route
from starlette.websockets import WebSocketDisconnect

from taskq import Backend, InMemoryBackend, Job
from taskq.api import create_app
from taskq.job import job_to_dict

TOKEN = "s3cret-Token_with.punct~+/="
AUTH = {"Authorization": f"Bearer {TOKEN}"}


class _RecordingBackend(InMemoryBackend):
    """Counts backend reads and re-drives, to show that a refused request never got that far."""

    def __init__(self) -> None:
        super().__init__()
        self.calls = 0

    def get(self, job_id: uuid.UUID) -> Job | None:
        self.calls += 1
        return super().get(job_id)

    def list_dead(self, queue: str | None = None, limit: int = 100) -> list[Job]:
        self.calls += 1
        return super().list_dead(queue, limit)

    def redrive(self, job_id: uuid.UUID, *, now: datetime | None = None) -> Job:
        self.calls += 1
        return super().redrive(job_id, now=now)


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": ""},
        {"Authorization": "Bearer"},
        {"Authorization": "Bearer "},
        {"Authorization": TOKEN},
        {"Authorization": f"Basic {TOKEN}"},
        {"Authorization": f"Bearer {TOKEN}x"},
        {"Authorization": f"Bearer {TOKEN[:-1]}"},
        {"Authorization": f"Bearer {TOKEN.upper()}"},
        {"Authorization": f"Bearer {TOKEN} extra"},
        {"Authorization": "Bearer café".encode("latin-1")},
        {"X-Api-Key": TOKEN},
    ],
)
def test_missing_or_wrong_credentials_are_401_before_the_backend_is_called(
    headers: dict[str, str | bytes],
) -> None:
    backend = _RecordingBackend()
    job = backend.enqueue(Job(task="t"))
    with TestClient(create_app(backend, token=TOKEN)) as client:
        response = client.get(f"/jobs/{job.id}", headers=headers)
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    assert response.json() == {"detail": "missing or invalid bearer token"}
    assert backend.calls == 0


def test_a_token_in_the_query_string_is_not_accepted() -> None:
    with TestClient(create_app(InMemoryBackend(), token=TOKEN)) as client:
        response = client.get(f"/jobs/{uuid.uuid4()}", params={"access_token": TOKEN})
    assert response.status_code == 401


def test_the_token_gives_access_to_a_job(backend: Backend) -> None:
    job = backend.enqueue(Job(task="t", payload={"n": 1}))
    with TestClient(create_app(backend, token=TOKEN)) as client:
        response = client.get(f"/jobs/{job.id}", headers=AUTH)
        missing = client.get(f"/jobs/{uuid.uuid4()}", headers=AUTH)
    stored = backend.get(job.id)
    assert stored is not None
    assert (response.status_code, response.json()) == (200, job_to_dict(stored))
    assert missing.status_code == 404


@pytest.mark.parametrize("value", [f"bearer {TOKEN}", f"BEARER {TOKEN}", f"Bearer   {TOKEN}"])
def test_the_scheme_is_case_insensitive_and_may_be_followed_by_spaces(value: str) -> None:
    with TestClient(create_app(InMemoryBackend(), token=TOKEN)) as client:
        response = client.get(f"/jobs/{uuid.uuid4()}", headers={"Authorization": value})
    assert response.status_code == 404


def test_healthz_needs_no_credentials() -> None:
    with TestClient(create_app(InMemoryBackend(), token=TOKEN)) as client:
        for headers in ({}, {"Authorization": "Bearer wrong"}, AUTH):
            response = client.get("/healthz", headers=headers)
            assert (response.status_code, response.json()) == (200, {"status": "ok"})


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/healthz"),
        ("HEAD", "/healthz"),
        ("GET", "/healthz/"),
        ("GET", "/healthz/more"),
        ("GET", "/openapi.json"),
        ("GET", "/no-such-path"),
        ("GET", "/jobs/not-a-uuid"),
        ("DELETE", f"/jobs/{uuid.uuid4()}"),
        ("GET", f"/jobs/{uuid.uuid4()}/redrive"),
        ("POST", "/jobs/dead"),
    ],
)
def test_nothing_else_is_public(method: str, path: str) -> None:
    """Not even the errors that would say which paths and methods exist."""
    with TestClient(create_app(InMemoryBackend(), token=TOKEN)) as client:
        response = client.request(method, path, follow_redirects=False)
    assert response.status_code == 401


def test_every_route_the_app_has_requires_the_token_except_healthz() -> None:
    """Covers routes that `create_app` gains later: each is requested without credentials."""
    backend = _RecordingBackend()
    app = create_app(backend, token=TOKEN)
    operations: list[tuple[str, str]] = []
    for route in app.routes:
        # A websocket route or a mount cannot be tried with a plain request, so
        # fail rather than skip it: whoever adds one extends this test.
        assert isinstance(route, Route), f"not covered by this test: {route!r}"
        path = re.sub(r"\{[^}]*\}", str(uuid.uuid4()), route.path)
        operations += [(method, path) for method in sorted(route.methods or ())]
    operations += [
        (method.upper(), re.sub(r"\{[^}]*\}", str(uuid.uuid4()), path))
        for path, methods in app.openapi()["paths"].items()
        for method in methods
    ]
    assert ("GET", "/healthz") in operations
    assert ("GET", "/readyz") in operations
    assert any(path.startswith("/jobs/") for _, path in operations)
    assert ("GET", "/jobs/dead") in operations
    assert any(path.endswith("/redrive") for _, path in operations)
    limit_methods = {
        method
        for method, path in operations
        if path.startswith("/queues/") and path.endswith("/rate-limit")
    }
    assert {"PUT", "GET", "DELETE"} <= limit_methods
    with TestClient(app) as client:
        public = {
            (method, path)
            for method, path in operations
            if client.request(method, path).status_code != 401
        }
    assert ("GET", "/openapi.json") in operations
    assert public == {("GET", "/healthz")}
    assert backend.calls == 0


def test_a_route_added_later_is_protected_by_default() -> None:
    app = create_app(InMemoryBackend(), token=TOKEN)
    calls: list[str] = []

    @app.post("/later")
    def added_later() -> None:
        calls.append("called")

    other = FastAPI()

    @other.get("/stats")
    def stats() -> None:
        calls.append("called")

    app.mount("/mounted", other)

    with TestClient(app) as client:
        assert client.post("/later").status_code == 401
        # Refused before the body is looked at, so not a 4xx about its content.
        bad_body = client.post(
            "/later", content=b"{not json", headers={"Content-Type": "application/json"}
        )
        assert bad_body.status_code == 401
        assert client.get("/mounted/stats").status_code == 401
        assert calls == []
        assert client.post("/later", headers=AUTH).status_code == 200
        assert client.get("/mounted/stats", headers=AUTH).status_code == 200
    assert calls == ["called", "called"]


def test_a_websocket_route_added_later_is_protected_by_default() -> None:
    app = create_app(InMemoryBackend(), token=TOKEN)

    @app.websocket("/events")
    async def events(websocket: WebSocket) -> None:
        await websocket.accept()
        await websocket.send_text("hello")
        await websocket.close()

    with TestClient(app) as client:
        with pytest.raises(WebSocketDisconnect) as refused, client.websocket_connect("/events"):
            pass
        assert refused.value.code == 1008
        with client.websocket_connect("/events", headers=AUTH) as websocket:
            assert websocket.receive_text() == "hello"


def test_mounted_under_a_prefix_only_healthz_is_public() -> None:
    parent = FastAPI()
    parent.mount("/admin", create_app(InMemoryBackend(), token=TOKEN))
    job_path = f"/admin/jobs/{uuid.uuid4()}"
    with TestClient(parent) as client:
        assert client.get("/admin/healthz").status_code == 200
        assert client.get(job_path).status_code == 401
        assert client.get(job_path, headers=AUTH).status_code == 404


def test_behind_a_root_path_only_healthz_is_public() -> None:
    """As with `uvicorn --root-path /taskq` behind a proxy that keeps the prefix."""
    app = create_app(InMemoryBackend(), token=TOKEN)
    with TestClient(app, root_path="/taskq") as client:
        assert client.get("/taskq/healthz").status_code == 200
        assert client.get(f"/taskq/jobs/{uuid.uuid4()}").status_code == 401


def test_the_token_is_compared_in_constant_time(monkeypatch: pytest.MonkeyPatch) -> None:
    compared: list[tuple[bytes, bytes]] = []
    real = hmac.compare_digest

    def spy(a: bytes, b: bytes) -> bool:
        compared.append((a, b))
        return real(a, b)

    monkeypatch.setattr("taskq.api.hmac.compare_digest", spy)
    with TestClient(create_app(InMemoryBackend(), token=TOKEN)) as client:
        client.get(f"/jobs/{uuid.uuid4()}", headers={"Authorization": "Bearer wrong"})
    # Digests, not the strings: equal lengths, so the token's length does not show.
    assert compared == [
        (hashlib.sha256(b"wrong").digest(), hashlib.sha256(TOKEN.encode()).digest())
    ]


def test_neither_the_token_nor_a_wrong_guess_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    app = create_app(InMemoryBackend(), token=TOKEN)
    with TestClient(app) as client:
        client.get(f"/jobs/{uuid.uuid4()}", headers=AUTH)
        response = client.get(
            f"/jobs/{uuid.uuid4()}", headers={"Authorization": "Bearer wrong-guess"}
        )
    # The test client logs request URLs, so there are records to look through.
    assert caplog.records
    for secret in (TOKEN, "wrong-guess"):
        assert secret not in caplog.text
        assert secret not in response.text
    assert TOKEN not in repr(app.user_middleware)


@pytest.mark.parametrize(
    "kwargs",
    [{}, {"token": None}, {"allow_unauthenticated": False}, {"allow_unauthenticated": None}],
)
def test_without_a_token_or_an_explicit_opt_out_there_is_no_app(
    kwargs: dict[str, object],
) -> None:
    with pytest.raises(ValueError, match="allow_unauthenticated=True"):
        create_app(InMemoryBackend(), **kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize("token", [TOKEN, ""])
def test_a_token_together_with_the_opt_out_is_an_error(token: str) -> None:
    with pytest.raises(ValueError, match="either"):
        create_app(InMemoryBackend(), token=token, allow_unauthenticated=True)


@pytest.mark.parametrize(
    "token", ["", " ", "hunter2\n", " hunter2", "hunter2 hunter3", "hunter2\x00", "huntér2"]
)
def test_an_unusable_token_is_refused_without_being_quoted(token: str) -> None:
    with pytest.raises(ValueError) as error:
        create_app(InMemoryBackend(), token=token)
    assert str(error.value) == "token must be non-empty printable ASCII without spaces"


def test_the_opt_out_serves_without_credentials() -> None:
    backend = InMemoryBackend()
    job = backend.enqueue(Job(task="t"))
    with TestClient(create_app(backend, allow_unauthenticated=True)) as client:
        assert client.get(f"/jobs/{job.id}").status_code == 200
