"""`GET /jobs/dead`, `POST /jobs/{id}/redrive` and `POST /jobs/dead/redrive` on the admin HTTP API
(DECISIONS.md D025, D042).

Tests that take the `backend` fixture run against the in-memory backend and
Postgres; the rest need no database.
"""

from __future__ import annotations

import asyncio
import inspect
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from taskq import Backend, InMemoryBackend, Job, JobStatus
from taskq.api import DEAD_LIMIT_DEFAULT, DEAD_LIMIT_MAX, MAX_QUEUE_LENGTH, create_app
from taskq.job import job_to_dict

TOKEN = "s3cret-Token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


class _RecordingBackend(InMemoryBackend):
    """Counts the calls the dead-letter routes make, to show a refused request made none."""

    def __init__(self) -> None:
        super().__init__()
        self.calls = 0

    def list_dead(self, queue: str | None = None, limit: int = 100) -> list[Job]:
        self.calls += 1
        return super().list_dead(queue, limit)

    def redrive(self, job_id: uuid.UUID, *, now: datetime | None = None) -> Job:
        self.calls += 1
        return super().redrive(job_id, now=now)

    def redrive_dead(
        self, queue: str | None = None, limit: int = 100, *, now: datetime | None = None
    ) -> int:
        self.calls += 1
        return super().redrive_dead(queue, limit, now=now)


def _client(backend: Backend) -> TestClient:
    return TestClient(create_app(backend, allow_unauthenticated=True))


def _kill(backend: Backend, task: str, *, queue: str = "default") -> Job:
    """Enqueue a one-attempt job and fail it, so that it ends DEAD with last_error "boom"."""
    backend.enqueue(Job(task=task, queue=queue, max_attempts=1))
    claimed = backend.claim(queue)
    assert claimed is not None and claimed.task == task
    backend.fail(claimed, "boom")
    dead = backend.get(claimed.id)
    assert dead is not None and dead.status is JobStatus.DEAD
    return dead


def _stored(backend: Backend, job_id: uuid.UUID) -> dict[str, Any]:
    job = backend.get(job_id)
    assert job is not None
    return job_to_dict(job)


# GET /jobs/dead


def test_no_dead_jobs_is_an_empty_array(backend: Backend) -> None:
    backend.enqueue(Job(task="still-queued"))
    with _client(backend) as client:
        response = client.get("/jobs/dead")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == []


def test_lists_dead_jobs_newest_first_in_the_job_json_shape(backend: Backend) -> None:
    first = _kill(backend, "first")
    second = _kill(backend, "second", queue="mail")
    backend.enqueue(Job(task="queued"))  # not dead: not listed
    running = backend.enqueue(Job(task="running", queue="busy"))
    assert backend.claim("busy") is not None
    with _client(backend) as client:
        response = client.get("/jobs/dead")
    assert response.status_code == 200
    assert response.json() == [job_to_dict(second), job_to_dict(first)]
    assert running.id not in {uuid.UUID(job["id"]) for job in response.json()}


def test_filters_by_queue_and_applies_the_limit(backend: Backend) -> None:
    _kill(backend, "a")
    _kill(backend, "m1", queue="mail")
    _kill(backend, "m2", queue="mail")
    _kill(backend, "b")
    with _client(backend) as client:
        tasks = lambda **params: [  # noqa: E731
            job["task"] for job in client.get("/jobs/dead", params=params).json()
        ]
        assert tasks(queue="mail") == ["m2", "m1"]
        assert tasks(limit=3) == ["b", "m2", "m1"]
        assert tasks(queue="mail", limit=1) == ["m2"]
        assert tasks(queue="nothing-here") == []


def test_an_empty_queue_filter_names_the_queue_called_empty_not_every_queue(
    backend: Backend,
) -> None:
    _kill(backend, "in-default")
    with _client(backend) as client:
        assert client.get("/jobs/dead", params={"queue": ""}).json() == []
        assert len(client.get("/jobs/dead").json()) == 1


def test_the_default_limit_is_the_backends(backend: Backend) -> None:
    assert inspect.signature(backend.list_dead).parameters["limit"].default == DEAD_LIMIT_DEFAULT
    for number in range(DEAD_LIMIT_DEFAULT + 1):
        _kill(backend, f"t{number}")
    with _client(backend) as client:
        assert len(client.get("/jobs/dead").json()) == DEAD_LIMIT_DEFAULT
        assert len(client.get("/jobs/dead", params={"limit": DEAD_LIMIT_DEFAULT + 1}).json()) == (
            DEAD_LIMIT_DEFAULT + 1
        )


def test_the_largest_limit_is_accepted() -> None:
    with _client(InMemoryBackend()) as client:
        response = client.get("/jobs/dead", params={"limit": DEAD_LIMIT_MAX})
    assert (response.status_code, response.json()) == (200, [])


@pytest.mark.parametrize(
    "limit", ["0", "-1", str(DEAD_LIMIT_MAX + 1), str(2**63), "abc", "1.5", "1e2", ""]
)
def test_a_limit_out_of_range_is_422_and_never_reaches_the_backend(limit: str) -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.get("/jobs/dead", params={"limit": limit})
    assert response.status_code == 422
    error = response.json()["detail"][0]
    assert error["loc"] == ["query", "limit"]
    assert sorted(error) == ["loc", "msg", "type"]  # not the input (D024)
    assert backend.calls == 0


@pytest.mark.parametrize(
    "queue", ["a\x00b", "\x00", "x" * (MAX_QUEUE_LENGTH + 1)], ids=["nul", "only-nul", "too-long"]
)
def test_a_queue_filter_postgres_cannot_compare_with_is_422(queue: str) -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.get("/jobs/dead", params={"queue": queue})
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", "queue"]
    assert backend.calls == 0


def test_the_longest_queue_filter_is_accepted(backend: Backend) -> None:
    queue = "q" * MAX_QUEUE_LENGTH
    dead = _kill(backend, "long-queue", queue=queue)
    with _client(backend) as client:
        response = client.get("/jobs/dead", params={"queue": queue})
    assert response.json() == [job_to_dict(dead)]


def test_dead_is_not_taken_for_a_job_id() -> None:
    """`/jobs/{job_id}` would answer 422 to "dead" if it were matched first."""

    class NoGet(InMemoryBackend):
        def get(self, job_id: uuid.UUID) -> Job | None:
            raise AssertionError("GET /jobs/dead must not look up a job")

    with _client(NoGet()) as client:
        response = client.get("/jobs/dead")
        other = client.get("/jobs/not-a-uuid")
    assert (response.status_code, response.json()) == (200, [])
    assert other.status_code == 422  # ordinary non-UUIDs are still refused


def test_a_job_can_still_be_fetched_by_id_next_to_the_dead_route(backend: Backend) -> None:
    dead = _kill(backend, "boom")
    with _client(backend) as client:
        assert client.get(f"/jobs/{dead.id}").json() == job_to_dict(dead)


# POST /jobs/{id}/redrive


def test_redrive_requeues_a_dead_job_and_a_worker_can_claim_it(backend: Backend) -> None:
    dead = _kill(backend, "flaky")
    assert dead.attempts == 1
    with _client(backend) as client:
        response = client.post(f"/jobs/{dead.id}/redrive")
        listed_after = client.get("/jobs/dead").json()
    assert response.status_code == 200
    body = response.json()
    assert (body["id"], body["status"], body["attempts"]) == (str(dead.id), "queued", 0)
    assert body["last_error"] == "boom"  # kept as history (D015)
    assert body == _stored(backend, dead.id)
    assert listed_after == []
    claimed = backend.claim("default")
    assert claimed is not None and claimed.id == dead.id
    assert claimed.attempts == 1


def test_redrive_of_an_unknown_job_is_404_and_changes_nothing(backend: Backend) -> None:
    other = _kill(backend, "other")
    missing = uuid.uuid4()
    with _client(backend) as client:
        response = client.post(f"/jobs/{missing}/redrive")
    assert response.status_code == 404
    assert response.json() == {"detail": f"no job {missing}"}
    assert backend.get(missing) is None
    assert _stored(backend, other.id) == job_to_dict(other)  # still dead, untouched


def test_redrive_of_a_job_that_is_not_dead_is_409_and_changes_nothing(backend: Backend) -> None:
    running = backend.enqueue(Job(task="first"))
    queued = backend.enqueue(Job(task="second"))
    claimed = backend.claim("default")  # the oldest due job: `first`
    assert claimed is not None and claimed.id == running.id
    done = backend.enqueue(Job(task="third", queue="done"))
    finished = backend.claim("done")
    assert finished is not None and finished.id == done.id
    backend.ack(finished)
    cases = [(running, "running"), (queued, "queued"), (done, "succeeded")]
    before = {job.id: _stored(backend, job.id) for job, _ in cases}
    with _client(backend) as client:
        for job, status in cases:
            response = client.post(f"/jobs/{job.id}/redrive")
            assert response.status_code == 409
            detail = response.json()["detail"]
            # The backend's own message, which says what the job is (its wording differs a little).
            assert detail.startswith(f"job {job.id} is not dead") and status in detail
    assert {job.id: _stored(backend, job.id) for job, _ in cases} == before


def test_redriving_a_job_twice_fails_the_second_time(backend: Backend) -> None:
    dead = _kill(backend, "once")
    with _client(backend) as client:
        first = client.post(f"/jobs/{dead.id}/redrive")
        second = client.post(f"/jobs/{dead.id}/redrive")
    assert (first.status_code, second.status_code) == (200, 409)
    assert _stored(backend, dead.id) == first.json()


def test_concurrent_redrives_of_one_job_succeed_exactly_once(
    backend: Backend, monkeypatch: pytest.MonkeyPatch
) -> None:
    dead = _kill(backend, "contested")
    clients = 8
    # Every request waits here until all of them are about to re-drive.
    together = threading.Barrier(clients, timeout=10)
    redrive = backend.redrive

    def redrive_together(job_id: uuid.UUID, *, now: datetime | None = None) -> Job:
        together.wait()
        return redrive(job_id, now=now)

    # The app calls `backend.redrive` when a request arrives, so this reaches it; the
    # barrier timing out would fail the test loudly if that ever stopped being so.
    monkeypatch.setattr(backend, "redrive", redrive_together)
    with _client(backend) as client, ThreadPoolExecutor(clients) as threads:
        requests = [threads.submit(client.post, f"/jobs/{dead.id}/redrive") for _ in range(clients)]
        responses = [request.result(timeout=30) for request in requests]
    assert sorted(r.status_code for r in responses) == [200] + [409] * (clients - 1)
    winner = next(r for r in responses if r.status_code == 200)
    assert winner.json() == _stored(backend, dead.id)
    assert (winner.json()["status"], winner.json()["attempts"]) == ("queued", 0)
    assert backend.claim("default") is not None  # one job, claimable once
    assert backend.claim("default") is None


# "dead" is not here: `POST /jobs/dead/redrive` is the bulk route (D042).
@pytest.mark.parametrize("job_id", ["42", "not-a-uuid", "deadbeef", str(uuid.uuid4())[:-1]])
def test_redrive_with_a_malformed_id_is_422_and_never_reaches_the_backend(job_id: str) -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.post(f"/jobs/{job_id}/redrive")
    assert response.status_code == 422
    error = response.json()["detail"][0]
    assert error["loc"] == ["path", "job_id"]
    assert sorted(error) == ["loc", "msg", "type"]
    assert backend.calls == 0


def test_only_the_documented_methods_are_allowed() -> None:
    with _client(InMemoryBackend()) as client:
        assert client.get(f"/jobs/{uuid.uuid4()}/redrive").status_code == 405
        assert client.put(f"/jobs/{uuid.uuid4()}/redrive").status_code == 405
        assert client.post("/jobs/dead").status_code == 405
        assert client.delete("/jobs/dead").status_code == 405
        assert client.get("/jobs/dead/redrive").status_code == 405
        assert client.put("/jobs/dead/redrive").status_code == 405
        assert client.delete("/jobs/dead/redrive").status_code == 405


# POST /jobs/dead/redrive (D042)


def _statuses(backend: Backend, *jobs: Job) -> list[tuple[str, int]]:
    return [
        (_stored(backend, job.id)["status"], _stored(backend, job.id)["attempts"]) for job in jobs
    ]


def test_bulk_redrive_requeues_every_dead_job_and_a_worker_can_claim_them(
    backend: Backend,
) -> None:
    first = _kill(backend, "first")
    second = _kill(backend, "second", queue="mail")
    backend.enqueue(Job(task="still-queued"))
    with _client(backend) as client:
        response = client.post("/jobs/dead/redrive")
        listed_after = client.get("/jobs/dead").json()
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {"redriven": 2}
    assert _statuses(backend, first, second) == [("queued", 0), ("queued", 0)]
    assert _stored(backend, first.id)["last_error"] == "boom"  # kept as history (D015)
    assert listed_after == []
    claimed = backend.claim("mail")
    assert claimed is not None and claimed.id == second.id and claimed.attempts == 1


def test_bulk_redrive_with_no_dead_jobs_is_zero(backend: Backend) -> None:
    queued = backend.enqueue(Job(task="still-queued"))
    with _client(backend) as client:
        response = client.post("/jobs/dead/redrive")
    assert (response.status_code, response.json()) == (200, {"redriven": 0})
    assert _stored(backend, queued.id) == job_to_dict(queued)


def test_bulk_redrive_takes_the_newest_up_to_the_limit_and_filters_by_queue(
    backend: Backend,
) -> None:
    a = _kill(backend, "a")
    m1 = _kill(backend, "m1", queue="mail")
    m2 = _kill(backend, "m2", queue="mail")
    b = _kill(backend, "b")
    with _client(backend) as client:
        assert client.post("/jobs/dead/redrive", params={"queue": "nothing-here"}).json() == {
            "redriven": 0
        }
        assert client.post("/jobs/dead/redrive", params={"queue": "mail", "limit": 1}).json() == {
            "redriven": 1
        }
        # The newest of the mail queue's two went, as `GET /jobs/dead?queue=mail&limit=1` shows.
        assert _statuses(backend, a, m1, m2, b) == [
            ("dead", 1),
            ("dead", 1),
            ("queued", 0),
            ("dead", 1),
        ]
        assert client.post("/jobs/dead/redrive", params={"limit": 2}).json() == {"redriven": 2}
        # Newest first among what is left: b and m1 (a is the oldest).
        assert _statuses(backend, a, m1, m2, b) == [
            ("dead", 1),
            ("queued", 0),
            ("queued", 0),
            ("queued", 0),
        ]
        assert client.post("/jobs/dead/redrive").json() == {"redriven": 1}
    assert _statuses(backend, a) == [("queued", 0)]


def test_an_empty_queue_filter_names_the_queue_called_empty_for_bulk_redrive_too(
    backend: Backend,
) -> None:
    dead = _kill(backend, "in-default")
    with _client(backend) as client:
        assert client.post("/jobs/dead/redrive", params={"queue": ""}).json() == {"redriven": 0}
        assert _statuses(backend, dead) == [("dead", 1)]
        assert client.post("/jobs/dead/redrive").json() == {"redriven": 1}


def test_bulk_redrive_default_limit_is_the_backends(backend: Backend) -> None:
    assert inspect.signature(backend.redrive_dead).parameters["limit"].default == DEAD_LIMIT_DEFAULT
    for number in range(DEAD_LIMIT_DEFAULT + 1):
        _kill(backend, f"t{number}")
    with _client(backend) as client:
        assert client.post("/jobs/dead/redrive").json() == {"redriven": DEAD_LIMIT_DEFAULT}
        assert len(client.get("/jobs/dead").json()) == 1


def test_the_largest_bulk_limit_is_accepted() -> None:
    with _client(InMemoryBackend()) as client:
        response = client.post("/jobs/dead/redrive", params={"limit": DEAD_LIMIT_MAX})
    assert (response.status_code, response.json()) == (200, {"redriven": 0})


@pytest.mark.parametrize(
    "limit", ["0", "-1", str(DEAD_LIMIT_MAX + 1), str(2**63), "abc", "1.5", "1e2", ""]
)
def test_a_bulk_limit_out_of_range_is_422_and_never_reaches_the_backend(limit: str) -> None:
    backend = _RecordingBackend()
    dead = _kill(backend, "boom")
    backend.calls = 0
    with _client(backend) as client:
        response = client.post("/jobs/dead/redrive", params={"limit": limit})
    assert response.status_code == 422
    error = response.json()["detail"][0]
    assert error["loc"] == ["query", "limit"]
    assert sorted(error) == ["loc", "msg", "type"]  # not the input (D024)
    assert backend.calls == 0
    assert _stored(backend, dead.id)["status"] == "dead"


@pytest.mark.parametrize(
    "queue", ["a\x00b", "\x00", "x" * (MAX_QUEUE_LENGTH + 1)], ids=["nul", "only-nul", "too-long"]
)
def test_a_bulk_queue_filter_postgres_cannot_compare_with_is_422(queue: str) -> None:
    backend = _RecordingBackend()
    dead = _kill(backend, "boom")
    backend.calls = 0
    with _client(backend) as client:
        response = client.post("/jobs/dead/redrive", params={"queue": queue})
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", "queue"]
    assert backend.calls == 0
    assert _stored(backend, dead.id)["status"] == "dead"


def test_the_longest_bulk_queue_filter_is_accepted(backend: Backend) -> None:
    queue = "q" * MAX_QUEUE_LENGTH
    dead = _kill(backend, "long-queue", queue=queue)
    with _client(backend) as client:
        response = client.post("/jobs/dead/redrive", params={"queue": queue})
    assert response.json() == {"redriven": 1}
    assert _statuses(backend, dead) == [("queued", 0)]


def test_bulk_redrive_is_not_taken_for_a_job_redrive() -> None:
    """`/jobs/{job_id}/redrive` would answer 422 to "dead" if it were matched first."""

    class NoSingleRedrive(InMemoryBackend):
        def redrive(self, job_id: uuid.UUID, *, now: datetime | None = None) -> Job:
            raise AssertionError("POST /jobs/dead/redrive must not re-drive one job")

    with _client(NoSingleRedrive()) as client:
        bulk = client.post("/jobs/dead/redrive")
        other = client.post("/jobs/not-a-uuid/redrive")
    assert (bulk.status_code, bulk.json()) == (200, {"redriven": 0})
    assert other.status_code == 422  # ordinary non-UUIDs are still refused


def test_a_single_re_drive_still_works_next_to_the_bulk_route(backend: Backend) -> None:
    dead = _kill(backend, "boom")
    with _client(backend) as client:
        response = client.post(f"/jobs/{dead.id}/redrive")
    assert response.status_code == 200
    assert response.json()["id"] == str(dead.id)


def test_concurrent_bulk_redrives_re_drive_each_death_once(backend: Backend) -> None:
    dead = [_kill(backend, f"t{number}") for number in range(12)]
    clients = 4
    with _client(backend) as client, ThreadPoolExecutor(clients) as threads:
        requests = [
            threads.submit(client.post, "/jobs/dead/redrive", params={"limit": 5})
            for _ in range(clients)
        ]
        counts = [request.result(timeout=30).json()["redriven"] for request in requests]
        # Postgres may skip rows another call holds, so the calls can add up to less than 12.
        # A job taken twice would be counted twice, so the sum is never more than the jobs.
        assert sum(counts) <= len(dead) and all(0 <= count <= 5 for count in counts)
        assert sum(status == "queued" for status, _ in _statuses(backend, *dead)) == sum(counts)
        # Calling again takes whatever was skipped.
        for _ in range(len(dead)):  # bounded: a bug that never reaches 0 fails, not hangs
            if not client.post("/jobs/dead/redrive", params={"limit": 5}).json()["redriven"]:
                break
    assert _statuses(backend, *dead) == [("queued", 0)] * len(dead)


# Failures and threads


class _UnreachableBackend(InMemoryBackend):
    def list_dead(self, queue: str | None = None, limit: int = 100) -> list[Job]:
        raise ConnectionError("could not connect to postgresql://taskq:hunter2@db")

    def redrive(self, job_id: uuid.UUID, *, now: datetime | None = None) -> Job:
        raise ConnectionError("could not connect to postgresql://taskq:hunter2@db")

    def redrive_dead(
        self, queue: str | None = None, limit: int = 100, *, now: datetime | None = None
    ) -> int:
        raise ConnectionError("could not connect to postgresql://taskq:hunter2@db")


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/jobs/dead"),
        ("POST", f"/jobs/{uuid.uuid4()}/redrive"),
        ("POST", "/jobs/dead/redrive"),
    ],
)
def test_backend_failure_is_a_500_that_does_not_leak_the_error(method: str, path: str) -> None:
    app = create_app(_UnreachableBackend(), allow_unauthenticated=True)
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.request(method, path)
    assert response.status_code == 500
    assert "hunter2" not in response.text


def test_the_backend_is_called_off_the_event_loop() -> None:
    """A blocking `list_dead` or `redrive` on the event loop would stall every other request."""
    on_event_loop: list[bool] = []

    def note() -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            on_event_loop.append(False)
        else:
            on_event_loop.append(True)

    class Probe(InMemoryBackend):
        def list_dead(self, queue: str | None = None, limit: int = 100) -> list[Job]:
            note()
            return []

        def redrive(self, job_id: uuid.UUID, *, now: datetime | None = None) -> Job:
            note()
            raise KeyError(job_id)

        def redrive_dead(
            self, queue: str | None = None, limit: int = 100, *, now: datetime | None = None
        ) -> int:
            note()
            return 0

    with _client(Probe()) as client:
        client.get("/jobs/dead")
        client.post(f"/jobs/{uuid.uuid4()}/redrive")
        client.post("/jobs/dead/redrive")
    assert on_event_loop == [False, False, False]


# Authentication (D023)


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/jobs/dead"),
        ("GET", "/jobs/dead?limit=0"),
        ("POST", f"/jobs/{uuid.uuid4()}/redrive"),
        ("POST", "/jobs/dead/redrive"),
        ("POST", "/jobs/dead/redrive?limit=0"),
    ],
)
def test_the_dead_letter_routes_need_the_token(method: str, path: str) -> None:
    backend = _RecordingBackend()
    with TestClient(create_app(backend, token=TOKEN)) as client:
        for headers in ({}, {"Authorization": "Bearer wrong"}):
            response = client.request(method, path, headers=headers)
            assert response.status_code == 401
    assert backend.calls == 0


def test_the_token_gives_access_to_all_three_routes() -> None:
    backend = InMemoryBackend()
    dead = _kill(backend, "boom")
    other = _kill(backend, "other")
    with TestClient(create_app(backend, token=TOKEN)) as client:
        listed = client.get("/jobs/dead", headers=AUTH)
        redriven = client.post(f"/jobs/{dead.id}/redrive", headers=AUTH)
        bulk = client.post("/jobs/dead/redrive", headers=AUTH)
    assert listed.json() == [job_to_dict(other), job_to_dict(dead)]
    assert redriven.status_code == 200
    assert redriven.json()["status"] == "queued"
    assert (bulk.status_code, bulk.json()) == (200, {"redriven": 1})  # `other`; `dead` is queued
    assert _stored(backend, other.id)["status"] == "queued"
