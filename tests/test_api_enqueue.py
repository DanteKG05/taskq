"""`POST /jobs` on the admin HTTP API (DECISIONS.md D024).

Tests that take the `backend` fixture run against the in-memory backend and
Postgres; the rest need no database.
"""

from __future__ import annotations

import asyncio
import json
import random
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from fastapi.testclient import TestClient

from taskq import Backend, InMemoryBackend, Job
from taskq.api import MAX_PAYLOAD_DEPTH, MAX_QUEUE_LENGTH, EnqueueRequest, create_app
from taskq.job import (
    MAX_ATTEMPTS_LIMIT,
    MAX_IDEMPOTENCY_KEY_LENGTH,
    MAX_PRIORITY,
    MIN_PRIORITY,
    job_to_dict,
)

JSON = {"Content-Type": "application/json"}


class _RecordingBackend(InMemoryBackend):
    """Counts enqueues, to show that a refused request stored nothing."""

    def __init__(self) -> None:
        super().__init__()
        self.enqueued = 0

    def enqueue(self, job: Job) -> Job:
        self.enqueued += 1
        return super().enqueue(job)


def _client(backend: Backend) -> TestClient:
    return TestClient(create_app(backend, allow_unauthenticated=True))


def _stored(backend: Backend, body: dict[str, Any]) -> Job:
    job = backend.get(uuid.UUID(body["id"]))
    assert job is not None
    return job


def _nested(depth: int) -> dict[str, Any]:
    """A payload whose objects and arrays nest `depth` deep, itself included."""
    inner: list[Any] = []
    for _ in range(depth - 2):
        inner = [inner]
    return {"nested": inner}


def test_post_adds_a_job_and_returns_it(backend: Backend) -> None:
    request = {
        "task": "send_email",
        "queue": "mail",
        "payload": {"to": "é@example.com", "n": [1, 2.5, None, True, {"deep": {}}]},
        "max_attempts": 5,
        "priority": -3,
        "idempotency_key": "welcome:42",
    }
    with _client(backend) as client:
        response = client.post("/jobs", json=request)
        fetched = client.get(f"/jobs/{response.json()['id']}")
    assert response.status_code == 201
    body = response.json()
    assert body == job_to_dict(_stored(backend, body)) == fetched.json()
    assert {name: body[name] for name in request} == request
    assert (body["status"], body["attempts"]) == ("queued", 0)
    claimed = backend.claim("mail")
    assert claimed is not None
    assert (str(claimed.id), claimed.payload) == (body["id"], request["payload"])


def test_only_the_task_is_required_and_the_rest_default_as_in_job(backend: Backend) -> None:
    with _client(backend) as client:
        response = client.post("/jobs", json={"task": "t"})
    assert response.status_code == 201
    body = response.json()
    expected = job_to_dict(Job(task="t"))
    for name in ("task", "queue", "payload", "max_attempts", "priority", "idempotency_key"):
        assert body[name] == expected[name], name
    assert _stored(backend, body).run_at <= Job(task="now").run_at  # due at once


def test_without_a_key_every_post_adds_a_job(backend: Backend) -> None:
    with _client(backend) as client:
        first = client.post("/jobs", json={"task": "t"})
        second = client.post("/jobs", json={"task": "t"})
    assert (first.status_code, second.status_code) == (201, 201)
    assert first.json()["id"] != second.json()["id"]


def test_a_taken_idempotency_key_is_200_with_the_stored_job(backend: Backend) -> None:
    with _client(backend) as client:
        first = client.post("/jobs", json={"task": "t", "idempotency_key": "k"})
        claimed = backend.claim()
        assert claimed is not None
        # Whatever the second request asks for, the stored job is returned as it is now.
        again = client.post(
            "/jobs",
            json={"task": "other", "payload": {"x": 1}, "priority": 9, "idempotency_key": "k"},
        )
        elsewhere = client.post(
            "/jobs", json={"task": "t", "queue": "mail", "idempotency_key": "k"}
        )
    assert (first.status_code, again.status_code, elsewhere.status_code) == (201, 200, 201)
    assert again.json() == job_to_dict(claimed)
    assert again.json()["id"] == first.json()["id"]
    assert backend.claim() is None  # the second request added nothing to "default"


def test_concurrent_posts_with_one_key_add_one_job(
    backend: Backend, monkeypatch: pytest.MonkeyPatch
) -> None:
    clients = 8
    # Every request waits here until all of them are about to enqueue.
    together = threading.Barrier(clients, timeout=10)
    enqueue = backend.enqueue

    def enqueue_together(job: Job) -> Job:
        together.wait()
        return enqueue(job)

    monkeypatch.setattr(backend, "enqueue", enqueue_together)
    with _client(backend) as client, ThreadPoolExecutor(clients) as threads:
        requests = [
            threads.submit(client.post, "/jobs", json={"task": "t", "idempotency_key": "k"})
            for _ in range(clients)
        ]
        responses = [request.result(timeout=30) for request in requests]
    assert sorted(r.status_code for r in responses) == [200] * (clients - 1) + [201]
    assert len({r.json()["id"] for r in responses}) == 1
    assert backend.claim() is not None
    assert backend.claim() is None


def test_the_largest_values_accepted_can_be_stored(backend: Backend) -> None:
    """The limits are ones Postgres can hold, indexes included."""
    # Four bytes each in UTF-8 and random, so the index entries cannot be compressed.
    rng = random.Random(66)
    queue, key = (
        "".join(chr(rng.randrange(0x10000, 0x2FFFF)) for _ in range(length))
        for length in (MAX_QUEUE_LENGTH, MAX_IDEMPOTENCY_KEY_LENGTH)
    )
    payload = _nested(MAX_PAYLOAD_DEPTH) | {
        "text": "\U0001f600 \x01 " + chr(0x2028) + " \\u0000",  # ends in six ordinary characters
        "numbers": [10**100, -1.5e-300, 2**63],
    }
    with _client(backend) as client:
        for priority in (MIN_PRIORITY, MAX_PRIORITY):
            request = {
                "task": "t" * 10_000,
                "queue": queue,
                "payload": payload,
                "max_attempts": MAX_ATTEMPTS_LIMIT,
                "priority": priority,
                # A different key each time, still four bytes per character.
                "idempotency_key": chr(0x30000 + (priority > 0)) + key[1:],
            }
            response = client.post("/jobs", json=request)
            assert response.status_code == 201
            body = client.get(f"/jobs/{response.json()['id']}").json()
            assert {name: body[name] for name in request} == request


@pytest.mark.parametrize(
    "body",
    [
        # Not a job at all.
        "",
        "{not json",
        "null",
        "[]",
        '"send_email"',
        "{}",
        # Wrong types: nothing is coerced.
        '{"task": 1}',
        '{"task": null}',
        '{"task": "t", "queue": null}',
        '{"task": "t", "payload": null}',
        '{"task": "t", "payload": [1]}',
        '{"task": "t", "payload": "{}"}',
        '{"task": "t", "max_attempts": "3"}',
        '{"task": "t", "max_attempts": 3.0}',
        '{"task": "t", "max_attempts": true}',
        '{"task": "t", "max_attempts": NaN}',
        '{"task": "t", "priority": "1"}',
        '{"task": "t", "priority": 1.5}',
        '{"task": "t", "priority": false}',
        '{"task": "t", "idempotency_key": 7}',
        # Fields the producer does not choose, and misspelled ones.
        '{"task": "t", "priorty": 1}',
        '{"task": "t", "status": "dead"}',
        '{"task": "t", "run_at": "2030-01-01T00:00:00Z"}',
        '{"task": "t", "id": "3f0c8e1a-6d5b-4c58-9a57-1f2d0f6f7a10"}',
        '{"task": "t", "\\ud800": 1}',
        # Values `Job` rejects.
        '{"task": ""}',
        '{"task": "t", "max_attempts": 0}',
        f'{{"task": "t", "priority": {MAX_PRIORITY + 1}}}',
        f'{{"task": "t", "priority": {MIN_PRIORITY - 1}}}',
        '{"task": "t", "idempotency_key": ""}',
        f'{{"task": "t", "idempotency_key": "{"k" * (MAX_IDEMPOTENCY_KEY_LENGTH + 1)}"}}',
        '{"task": "t", "idempotency_key": "a\\u0000b"}',
        '{"task": "t", "idempotency_key": "\\ud800"}',
        # Values Postgres cannot store.
        f'{{"task": "t", "max_attempts": {MAX_ATTEMPTS_LIMIT + 1}}}',
        f'{{"task": "t", "queue": "{"q" * (MAX_QUEUE_LENGTH + 1)}"}}',
        '{"task": "a\\u0000b"}',
        '{"task": "\\udcff"}',
        '{"task": "t", "queue": "a\\u0000b"}',
        '{"task": "t", "queue": "\\ud800"}',
        '{"task": "t", "payload": {"x": NaN}}',
        '{"task": "t", "payload": {"x": Infinity}}',
        '{"task": "t", "payload": {"x": [1, {"y": -Infinity}]}}',
        '{"task": "t", "payload": {"x": 1e999}}',
        '{"task": "t", "payload": {"x": "a\\u0000b"}}',
        '{"task": "t", "payload": {"x": [["\\ud800"]]}}',
        '{"task": "t", "payload": {"a\\u0000b": 1}}',
        '{"task": "t", "payload": {"x": {"\\udcff": 1}}}',
        json.dumps({"task": "t", "payload": _nested(MAX_PAYLOAD_DEPTH + 1)}),
        json.dumps({"task": "t", "payload": _nested(500)}),
    ],
)
def test_invalid_input_is_422_and_stores_nothing(body: str) -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.post("/jobs", content=body.encode(), headers=JSON)
    assert response.status_code == 422, response.text
    errors = response.json()["detail"]
    assert errors
    assert all(sorted(error) == ["loc", "msg", "type"] for error in errors)
    assert all(error["loc"][0] == "body" for error in errors)
    assert backend.enqueued == 0


def test_a_surrogate_sent_as_raw_bytes_is_422() -> None:
    """The JSON parser lets these through, as it does the `\\ud800` escape."""
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.post("/jobs", content=b'{"task": "\xed\xa0\x80"}', headers=JSON)
    assert response.status_code == 422
    assert backend.enqueued == 0


@pytest.mark.parametrize(
    ("fields", "name"),
    [
        ({"task": ""}, "task"),
        ({"task": "a\x00b"}, "task"),
        ({"queue": "a\x00b"}, "queue"),
        ({"queue": "q" * (MAX_QUEUE_LENGTH + 1)}, "queue"),
        ({"payload": {"x": "a\x00b"}}, "payload"),
        ({"payload": _nested(MAX_PAYLOAD_DEPTH + 1)}, "payload"),
        ({"max_attempts": 0}, "max_attempts"),
        ({"max_attempts": MAX_ATTEMPTS_LIMIT + 1}, "max_attempts"),
        ({"priority": MIN_PRIORITY - 1}, "priority"),
        ({"idempotency_key": ""}, "idempotency_key"),
        ({"idempotency_key": "a\x00b"}, "idempotency_key"),
    ],
)
def test_a_422_names_the_field(fields: dict[str, Any], name: str) -> None:
    with _client(InMemoryBackend()) as client:
        response = client.post("/jobs", json={"task": "t"} | fields)
    assert response.status_code == 422
    assert [error["loc"] for error in response.json()["detail"]] == [["body", name]]


def test_a_rule_of_job_that_the_model_does_not_repeat_is_still_a_422(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def refuse(job: Job) -> None:
        raise ValueError("a new rule")

    backend = _RecordingBackend()
    with _client(backend) as client:
        monkeypatch.setattr(Job, "__post_init__", refuse)
        response = client.post("/jobs", json={"task": "t"})
    assert response.status_code == 422
    assert response.json()["detail"] == [
        {"type": "value_error", "loc": ["body"], "msg": "a new rule"}
    ]
    assert backend.enqueued == 0


def test_a_422_says_where_and_why_without_the_input_value() -> None:
    with _client(InMemoryBackend()) as client:
        wrong_type = client.post("/jobs", json={"task": "t", "max_attempts": "hunter2"})
        refused = client.post("/jobs", json={"task": "t", "payload": {"k": "hunter2\x00"}})
    assert wrong_type.json()["detail"][0]["loc"] == ["body", "max_attempts"]
    assert refused.json()["detail"] == [
        {
            "type": "value_error",
            "loc": ["body", "payload"],
            "msg": "payload strings must not contain NUL characters",
        }
    ]
    assert "hunter2" not in wrong_type.text + refused.text


@pytest.mark.parametrize("content_type", [None, "text/plain", "application/x-www-form-urlencoded"])
def test_a_body_not_declared_as_json_is_422_and_stores_nothing(content_type: str | None) -> None:
    """A web page elsewhere can send these without a CORS preflight."""
    backend = _RecordingBackend()
    headers = {} if content_type is None else {"Content-Type": content_type}
    with _client(backend) as client:
        response = client.post("/jobs", content=b'{"task": "t"}', headers=headers)
    assert response.status_code == 422
    assert backend.enqueued == 0


@pytest.mark.parametrize(
    "body",
    [
        b'{"task": "\xff"}',  # not UTF-8
        b'{"task": "t", "payload": {"n": ' + b"9" * 5000 + b"}}",  # too many digits to parse
        b'{"task": "t", "payload": {"x": ' + b"[" * 100_000 + b"]" * 100_000 + b"}}",
    ],
    ids=["not-utf-8", "huge-integer", "very-deep"],
)
def test_a_body_that_cannot_be_decoded_is_400_and_stores_nothing(body: bytes) -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.post("/jobs", content=body, headers=JSON)
    assert response.status_code == 400
    assert backend.enqueued == 0


def test_posting_needs_the_token() -> None:
    backend = _RecordingBackend()
    with TestClient(create_app(backend, token="s3cret")) as client:
        missing = client.post("/jobs", json={"task": "t"})
        wrong = client.post("/jobs", json={"task": "t"}, headers={"Authorization": "Bearer nope"})
        assert backend.enqueued == 0
        right = client.post("/jobs", json={"task": "t"}, headers={"Authorization": "Bearer s3cret"})
    assert (missing.status_code, wrong.status_code, right.status_code) == (401, 401, 201)
    assert backend.enqueued == 1


def test_a_backend_failure_is_a_500_that_does_not_leak_the_error() -> None:
    class Unreachable(InMemoryBackend):
        def enqueue(self, job: Job) -> Job:
            raise ConnectionError("could not connect to postgresql://taskq:hunter2@db")

    app = create_app(Unreachable(), allow_unauthenticated=True)
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.post("/jobs", json={"task": "t"})
    assert response.status_code == 500
    assert "hunter2" not in response.text


def test_enqueue_is_called_off_the_event_loop() -> None:
    on_event_loop: list[bool] = []

    class Probe(InMemoryBackend):
        def enqueue(self, job: Job) -> Job:
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                on_event_loop.append(False)
            else:
                on_event_loop.append(True)
            return super().enqueue(job)

    with _client(Probe()) as client:
        client.post("/jobs", json={"task": "t"})
    assert on_event_loop == [False]


def test_the_limits_of_a_job_and_of_the_api_are_the_same_numbers() -> None:
    """`Job` and the request model share one definition of each limit (D043)."""
    from taskq import job

    assert MAX_QUEUE_LENGTH is job.MAX_QUEUE_LENGTH
    fields = EnqueueRequest.model_json_schema()["properties"]
    assert fields["queue"]["maxLength"] == job.MAX_QUEUE_LENGTH
    assert fields["max_attempts"]["maximum"] == job.MAX_ATTEMPTS_LIMIT


def test_the_schema_describes_the_request_and_both_successes() -> None:
    with _client(InMemoryBackend()) as client:
        schema = client.get("/openapi.json").json()
    operation = schema["paths"]["/jobs"]["post"]
    assert {"200", "201", "400", "422"} <= set(operation["responses"])
    request = schema["components"]["schemas"]["EnqueueRequest"]
    assert request["required"] == ["task"]
    assert request["additionalProperties"] is False
    fields = request["properties"]
    assert fields["task"]["minLength"] == 1
    assert fields["queue"]["maxLength"] == MAX_QUEUE_LENGTH
    assert (fields["max_attempts"]["minimum"], fields["max_attempts"]["maximum"]) == (
        1,
        MAX_ATTEMPTS_LIMIT,
    )
    assert (fields["priority"]["minimum"], fields["priority"]["maximum"]) == (
        MIN_PRIORITY,
        MAX_PRIORITY,
    )
    key = fields["idempotency_key"]["anyOf"][0]
    assert (key["minLength"], key["maxLength"]) == (1, MAX_IDEMPOTENCY_KEY_LENGTH)
