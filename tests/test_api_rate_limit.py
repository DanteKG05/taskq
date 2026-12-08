"""`PUT`, `GET` and `DELETE /queues/{queue}/rate-limit` on the admin HTTP API (DECISIONS.md D027).

Tests that take the `backend` fixture run against the in-memory backend and
Postgres; the rest need no database.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from taskq import Backend, InMemoryBackend, Job, RateLimit
from taskq.api import MAX_QUEUE_LENGTH, create_app
from taskq.ratelimit import MAX_BURST

TOKEN = "s3cret-Token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


class _RecordingBackend(InMemoryBackend):
    """Counts the rate-limit calls, to show that a refused request made none."""

    def __init__(self) -> None:
        super().__init__()
        self.calls = 0

    def set_rate_limit(
        self, queue: str, limit: RateLimit | None, *, now: datetime | None = None
    ) -> None:
        self.calls += 1
        super().set_rate_limit(queue, limit, now=now)

    def get_rate_limit(self, queue: str) -> RateLimit | None:
        self.calls += 1
        return super().get_rate_limit(queue)


def _client(backend: Backend) -> TestClient:
    return TestClient(create_app(backend, allow_unauthenticated=True))


def _url(queue: str) -> str:
    return f"/queues/{queue}/rate-limit"


def _drain(backend: Backend, queue: str, jobs: int) -> int:
    """Enqueue `jobs` jobs in `queue`, claim until `claim` returns None; the number claimed."""
    for _ in range(jobs):
        backend.enqueue(Job(task="t", queue=queue))
    claimed = 0
    while backend.claim(queue) is not None:
        claimed += 1
    return claimed


# PUT


def test_put_sets_the_limit_and_returns_it(backend: Backend) -> None:
    with _client(backend) as client:
        response = client.put(_url("mail"), json={"rate": 10, "burst": 20})
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {"queue": "mail", "rate": 10.0, "burst": 20}
    assert backend.get_rate_limit("mail") == RateLimit(rate=10, burst=20)
    assert backend.get_rate_limit("default") is None


def test_the_body_is_the_same_on_every_backend_for_an_integer_and_a_fractional_rate(
    backend: Backend,
) -> None:
    with _client(backend) as client:
        assert client.put(_url("a"), json={"rate": 3, "burst": 1}).json()["rate"] == 3.0
        assert client.put(_url("b"), json={"rate": 0.25, "burst": 1}).json()["rate"] == 0.25
        assert client.get(_url("a")).json()["rate"] == 3.0


def test_put_takes_the_largest_burst(backend: Backend) -> None:
    with _client(backend) as client:
        response = client.put(_url("mail"), json={"rate": 1, "burst": MAX_BURST})
    assert response.status_code == 200
    assert response.json()["burst"] == MAX_BURST


def test_put_replaces_a_limit(backend: Backend) -> None:
    with _client(backend) as client:
        client.put(_url("mail"), json={"rate": 10, "burst": 20})
        client.put(_url("mail"), json={"rate": 1, "burst": 2})
    assert backend.get_rate_limit("mail") == RateLimit(rate=1, burst=2)


def test_a_limit_set_over_http_is_enforced_by_claim(backend: Backend) -> None:
    with _client(backend) as client:
        client.put(_url("mail"), json={"rate": 0.001, "burst": 2})
    assert _drain(backend, "mail", 5) == 2  # a token takes 1000 s to come back


def test_putting_the_same_limit_again_does_not_refill_the_bucket(backend: Backend) -> None:
    """A client that sets its limits at every start must not hand out a burst each time (D026)."""
    for _ in range(3):
        backend.enqueue(Job(task="t", queue="mail"))
    body = {"rate": 0.001, "burst": 2}
    with _client(backend) as client:
        client.put(_url("mail"), json=body)
        assert backend.claim("mail") is not None
        assert backend.claim("mail") is not None
        assert client.put(_url("mail"), json=body).status_code == 200
    assert backend.claim("mail") is None


def test_a_queue_name_may_contain_slashes_and_encoded_characters(backend: Backend) -> None:
    with _client(backend) as client:
        for queue, path in [
            ("tenant/42/mail", "tenant/42/mail"),
            ("a b", "a%20b"),
            ("café", "caf%C3%A9"),
            ("rate-limit", "rate-limit"),  # looks like the suffix
            ("x/rate-limit", "x/rate-limit"),
            ("100%", "100%25"),
            ("?q=1#f", "%3Fq=1%23f"),
        ]:
            response = client.put(_url(path), json={"rate": 2, "burst": 3})
            assert (response.status_code, response.json()["queue"]) == (200, queue)
            assert backend.get_rate_limit(queue) == RateLimit(rate=2, burst=3)
            assert client.get(_url(path)).json()["queue"] == queue


def test_a_queue_called_the_empty_string_can_be_limited(backend: Backend) -> None:
    with _client(backend) as client:
        assert client.put("/queues//rate-limit", json={"rate": 2, "burst": 3}).status_code == 200
    assert backend.get_rate_limit("") == RateLimit(rate=2, burst=3)


@pytest.mark.parametrize(
    ("body", "field"),
    [
        ({"rate": 0, "burst": 1}, "rate"),
        ({"rate": -1, "burst": 1}, "rate"),
        ({"rate": 0.0, "burst": 1}, "rate"),
        ({"rate": 10**400, "burst": 1}, "rate"),
        ({"rate": "5", "burst": 1}, "rate"),
        ({"rate": True, "burst": 1}, "rate"),
        ({"rate": None, "burst": 1}, "rate"),
        ({"rate": [5], "burst": 1}, "rate"),
        ({"burst": 1}, "rate"),
        ({"rate": 1, "burst": 0}, "burst"),
        ({"rate": 1, "burst": -1}, "burst"),
        ({"rate": 1, "burst": MAX_BURST + 1}, "burst"),
        ({"rate": 1, "burst": 2**63}, "burst"),
        ({"rate": 1, "burst": 1.5}, "burst"),
        ({"rate": 1, "burst": 2.0}, "burst"),
        ({"rate": 1, "burst": "2"}, "burst"),
        ({"rate": 1, "burst": True}, "burst"),
        ({"rate": 1, "burst": None}, "burst"),
        ({"rate": 1}, "burst"),
        ({"rate": 1, "burst": 1, "bursts": 5}, "bursts"),  # a misspelled extra field
    ],
)
def test_a_limit_that_ratelimit_refuses_is_422_and_changes_nothing(
    body: dict[str, Any], field: str
) -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.put(_url("mail"), json=body)
    assert response.status_code == 422
    errors = response.json()["detail"]
    assert errors and all(error["loc"][:1] == ["body"] for error in errors)
    assert field in {error["loc"][1] for error in errors}
    assert all(set(error) == {"type", "loc", "msg"} for error in errors)  # no input echoed
    assert backend.calls == 0
    assert backend.get_rate_limit("mail") is None


@pytest.mark.parametrize(
    "raw",
    [
        b'{"rate": NaN, "burst": 1}',
        b'{"rate": Infinity, "burst": 1}',
        b'{"rate": -Infinity, "burst": 1}',
        b'{"rate": 1e999, "burst": 1}',  # overflows to infinity without the Infinity literal
    ],
)
def test_nan_and_infinity_in_the_body_are_422(raw: bytes) -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.put(
            _url("mail"), content=raw, headers={"content-type": "application/json"}
        )
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", "rate"]
    assert backend.calls == 0


@pytest.mark.parametrize(
    "kwargs",
    [
        {},  # no body
        {"content": b'{"rate": 1, "burst": 1}'},  # not declared as JSON (D024)
        {"json": [1, 2]},
        {"json": "text"},
        {"content": b"{not json", "headers": {"content-type": "application/json"}},
    ],
)
def test_a_body_that_is_not_a_limit_is_422(kwargs: dict[str, Any]) -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.put(_url("mail"), **kwargs)
    assert response.status_code == 422
    assert backend.calls == 0


def test_a_body_that_cannot_be_decoded_is_400() -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        response = client.put(
            _url("mail"), content=b'{"rate": "\xff"}', headers={"content-type": "application/json"}
        )
    assert response.status_code == 400
    assert backend.calls == 0


def test_a_queue_name_postgres_cannot_store_is_422_and_never_reaches_the_backend() -> None:
    backend = _RecordingBackend()
    with _client(backend) as client:
        responses = [
            client.put(_url("a%00b"), json={"rate": 1, "burst": 1}),
            client.get(_url("a%00b")),
            client.delete(_url("a%00b")),
        ]
    for response in responses:
        assert response.status_code == 422
        assert response.json()["detail"][0]["loc"] == ["path", "queue"]
    assert backend.calls == 0


def test_the_longest_queue_name_is_accepted_and_a_longer_one_is_422(backend: Backend) -> None:
    with _client(backend) as client:
        ok = client.put(_url("q" * MAX_QUEUE_LENGTH), json={"rate": 1, "burst": 1})
        too_long = client.put(_url("q" * (MAX_QUEUE_LENGTH + 1)), json={"rate": 1, "burst": 1})
    assert ok.status_code == 200
    assert too_long.status_code == 422
    assert too_long.json()["detail"][0]["loc"] == ["path", "queue"]
    assert backend.get_rate_limit("q" * (MAX_QUEUE_LENGTH + 1)) is None


def test_a_trailing_slash_is_redirected_to_the_route_not_read_as_part_of_the_queue(
    backend: Backend,
) -> None:
    """`{queue:path}` is greedy: pin that "a/" is not taken as the queue name."""
    backend.set_rate_limit("a", RateLimit(rate=1, burst=1))
    with _client(backend) as client:
        response = client.get(_url("a") + "/", follow_redirects=False)
        assert response.status_code == 307
        assert response.headers["location"].endswith(_url("a"))
        assert client.get(_url("a") + "/").json()["queue"] == "a"
    assert backend.get_rate_limit("a/") is None


def test_a_failing_backend_is_a_500_on_every_route() -> None:
    class Failing(InMemoryBackend):
        def set_rate_limit(
            self, queue: str, limit: RateLimit | None, *, now: datetime | None = None
        ) -> None:
            raise RuntimeError("database is down")

        def get_rate_limit(self, queue: str) -> RateLimit | None:
            raise RuntimeError("database is down")

    app = create_app(Failing(), allow_unauthenticated=True)
    with TestClient(app, raise_server_exceptions=False) as client:
        assert client.put(_url("q"), json={"rate": 1, "burst": 1}).status_code == 500
        assert client.get(_url("q")).status_code == 500
        assert client.delete(_url("q")).status_code == 500


# GET


def test_get_returns_the_limit_in_the_shape_put_returned(backend: Backend) -> None:
    with _client(backend) as client:
        put = client.put(_url("mail"), json={"rate": 10, "burst": 20})
        got = client.get(_url("mail"))
    assert got.status_code == 200
    assert got.json() == put.json()


def test_get_is_404_for_a_queue_without_a_limit(backend: Backend) -> None:
    backend.set_rate_limit("other", RateLimit(rate=1, burst=1))
    with _client(backend) as client:
        response = client.get(_url("mail"))
    assert response.status_code == 404
    assert response.json() == {"detail": "queue 'mail' has no rate limit"}


# DELETE


def test_delete_lifts_the_limit(backend: Backend) -> None:
    with _client(backend) as client:
        client.put(_url("mail"), json={"rate": 0.001, "burst": 1})
        client.put(_url("other"), json={"rate": 0.001, "burst": 1})
        assert _drain(backend, "mail", 3) == 1
        response = client.delete(_url("mail"))
        assert (response.status_code, response.content) == (204, b"")
        assert client.get(_url("mail")).status_code == 404
        assert client.get(_url("other")).status_code == 200
    assert backend.get_rate_limit("mail") is None
    assert _drain(backend, "mail", 0) == 2  # the two jobs left are no longer capped


def test_delete_on_a_queue_without_a_limit_is_204_every_time(backend: Backend) -> None:
    with _client(backend) as client:
        assert [client.delete(_url("mail")).status_code for _ in range(2)] == [204, 204]


def test_a_limit_set_after_a_delete_starts_with_a_full_bucket(backend: Backend) -> None:
    with _client(backend) as client:
        client.put(_url("mail"), json={"rate": 0.001, "burst": 2})
        assert _drain(backend, "mail", 3) == 2
        client.delete(_url("mail"))
        client.put(_url("mail"), json={"rate": 0.001, "burst": 2})
    assert _drain(backend, "mail", 0) == 1  # the job left; the bucket was full again
    assert _drain(backend, "mail", 3) == 1  # and now holds one token


# the token (D023)


def test_the_routes_need_the_bearer_token() -> None:
    backend = _RecordingBackend()
    with TestClient(create_app(backend, token=TOKEN)) as client:
        for method, kwargs in [
            ("PUT", {"json": {"rate": 1, "burst": 1}}),
            ("GET", {}),
            ("DELETE", {}),
        ]:
            response = client.request(method, _url("mail"), **kwargs)
            assert response.status_code == 401, method
            assert response.headers["www-authenticate"] == "Bearer"
        assert backend.calls == 0
        put = client.put(_url("mail"), json={"rate": 1, "burst": 1}, headers=AUTH)
        assert put.status_code == 200
        assert client.get(_url("mail"), headers=AUTH).status_code == 200
        assert client.delete(_url("mail"), headers=AUTH).status_code == 204
