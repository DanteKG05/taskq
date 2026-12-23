"""`GET /metrics` on the admin HTTP API (DECISIONS.md D041).

Tests that take the `backend` fixture run against the in-memory backend and
Postgres; the rest need no database. The cache is driven by a fake clock, so
nothing here sleeps.
"""

from __future__ import annotations

import math
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from fastapi.testclient import TestClient

from taskq import Backend, InMemoryBackend, Job, JobStatus, RateLimit
from taskq.api import STATS_CACHE_SECONDS, create_app

TOKEN = "s3cret-Token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
HEADER = (
    "# HELP taskq_jobs Jobs by queue and status, as of the last count.\n# TYPE taskq_jobs gauge\n"
)


class _FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class _CountingBackend(InMemoryBackend):
    """Counts `stats()` calls: each one reads the whole jobs table on Postgres (D029)."""

    def __init__(self) -> None:
        super().__init__()
        self.stats_calls = 0

    def stats(self, queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
        self.stats_calls += 1
        return super().stats(queue)


def _client(backend: Backend, **options: Any) -> TestClient:
    return TestClient(create_app(backend, allow_unauthenticated=True, **options))


def _queued(text: str, queue: str) -> int:
    """The `queued` count of `queue` in a scrape."""
    prefix = f'taskq_jobs{{queue="{queue}",status="queued"}} '
    (line,) = (line for line in text.splitlines() if line.startswith(prefix))
    return int(line.removeprefix(prefix))


def _samples(text: str) -> list[str]:
    return [line for line in text.splitlines() if not line.startswith("#")]


# The response


def test_an_empty_database_serves_the_family_without_series() -> None:
    with _client(InMemoryBackend()) as client:
        response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"] == CONTENT_TYPE
    assert response.text == HEADER


def test_every_queue_and_status_is_a_series_with_its_count(backend: Backend) -> None:
    # mail ends with 3 running, 1 succeeded and 1 dead; sms with 1 queued.
    for _ in range(4):
        backend.enqueue(Job(task="send", queue="mail"))
    backend.enqueue(Job(task="doomed", queue="mail", max_attempts=1, priority=-1))
    backend.enqueue(Job(task="send", queue="sms"))
    acked = backend.claim("mail")
    assert acked is not None
    backend.ack(acked)
    for _ in range(3):
        assert backend.claim("mail") is not None  # stay running
    doomed = backend.claim("mail")  # the lowest priority is claimed last
    assert doomed is not None and doomed.task == "doomed"
    backend.fail(doomed, "boom")  # its only attempt: dead

    with _client(backend) as client:
        response = client.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"] == CONTENT_TYPE
    assert response.text == HEADER + (
        'taskq_jobs{queue="mail",status="queued"} 0\n'
        'taskq_jobs{queue="mail",status="running"} 3\n'
        'taskq_jobs{queue="mail",status="succeeded"} 1\n'
        'taskq_jobs{queue="mail",status="dead"} 1\n'
        'taskq_jobs{queue="sms",status="queued"} 1\n'
        'taskq_jobs{queue="sms",status="running"} 0\n'
        'taskq_jobs{queue="sms",status="succeeded"} 0\n'
        'taskq_jobs{queue="sms",status="dead"} 0\n'
    )


def test_a_queue_name_with_a_quote_a_backslash_and_a_line_feed_is_escaped(backend: Backend) -> None:
    backend.enqueue(Job(task="t", queue='a"b\\c\nd'))
    with _client(backend) as client:
        text = client.get("/metrics").text

    # Backslash, quote and line feed, each as the format escapes it.
    assert _samples(text)[0] == 'taskq_jobs{queue="a\\"b\\\\c\\nd",status="queued"} 1'
    # The line feed did not start a new line: all four series are whole lines.
    assert len(_samples(text)) == 4
    assert all(line.startswith("taskq_jobs{") for line in _samples(text))


def test_a_queue_with_no_jobs_has_no_series(backend: Backend) -> None:
    backend.enqueue(Job(task="t", queue="busy"))
    backend.set_rate_limit("limited", RateLimit(rate=1, burst=1))  # a limit is not a job (D029)
    with _client(backend) as client:
        text = client.get("/metrics").text

    assert 'queue="busy"' in text
    assert "limited" not in text


def test_a_count_the_backend_returns_with_a_lone_surrogate_is_still_served() -> None:
    # Neither backend can hold such a queue name (D038), but a third-party one might;
    # the scrape must not turn into a 500 for every other queue.
    class Odd(InMemoryBackend):
        def stats(self, queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
            return {"a\ud800b": dict.fromkeys(JobStatus, 0), "ok": dict.fromkeys(JobStatus, 1)}

    with _client(Odd()) as client:
        response = client.get("/metrics")

    assert response.status_code == 200
    assert 'taskq_jobs{queue="ok",status="dead"} 1' in response.text


# Authentication (D023)


def test_metrics_needs_the_token_and_a_refused_scrape_does_not_count_jobs() -> None:
    backend = _CountingBackend()
    with TestClient(create_app(backend, token=TOKEN)) as client:
        assert client.get("/metrics").status_code == 401
        assert client.get("/metrics", headers={"Authorization": "Bearer nope"}).status_code == 401
        assert backend.stats_calls == 0
        # What a Prometheus `authorization:` block sends.
        response = client.get("/metrics", headers=AUTH)
    assert response.status_code == 200
    assert response.text == HEADER
    assert backend.stats_calls == 1


# The cache (D041)


def test_scrapes_within_the_interval_share_one_count() -> None:
    backend, clock = _CountingBackend(), _FakeClock()
    backend.enqueue(Job(task="t", queue="q"))
    with _client(backend, stats_cache_seconds=10, clock=clock) as client:
        assert _queued(client.get("/metrics").text, "q") == 1
        backend.enqueue(Job(task="t", queue="q"))
        clock.now += 9.9
        assert _queued(client.get("/metrics").text, "q") == 1  # the count of 9.9 s ago
        assert backend.stats_calls == 1


def test_a_scrape_after_the_interval_counts_again() -> None:
    backend, clock = _CountingBackend(), _FakeClock()
    backend.enqueue(Job(task="t", queue="q"))
    with _client(backend, stats_cache_seconds=10, clock=clock) as client:
        client.get("/metrics")
        backend.enqueue(Job(task="t", queue="q"))
        clock.now += 10
        assert _queued(client.get("/metrics").text, "q") == 2
        assert backend.stats_calls == 2
        # And that count is the new one for another interval.
        clock.now += 9.9
        client.get("/metrics")
        assert backend.stats_calls == 2


def test_an_interval_of_zero_counts_on_every_scrape() -> None:
    backend, clock = _CountingBackend(), _FakeClock()
    with _client(backend, stats_cache_seconds=0, clock=clock) as client:
        for expected in (1, 2, 3):
            client.get("/metrics")
            assert backend.stats_calls == expected


def test_the_default_interval_is_ten_seconds() -> None:
    assert STATS_CACHE_SECONDS == 10.0
    backend, clock = _CountingBackend(), _FakeClock()
    with _client(backend, clock=clock) as client:
        client.get("/metrics")
        clock.now += 9.9
        client.get("/metrics")
        assert backend.stats_calls == 1
        clock.now += 0.1
        client.get("/metrics")
        assert backend.stats_calls == 2


def test_the_interval_counts_from_the_end_of_a_slow_count() -> None:
    clock = _FakeClock()

    class Slow(_CountingBackend):
        def stats(self, queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
            clock.now += 6  # a count that takes 6 s
            return super().stats(queue)

    backend = Slow()
    with _client(backend, stats_cache_seconds=10, clock=clock) as client:
        client.get("/metrics")  # starts at 1000, counted at 1006
        clock.now += 9  # 1015: 15 s after the start, 9 s after the count
        client.get("/metrics")
        assert backend.stats_calls == 1
        clock.now += 1
        client.get("/metrics")
        assert backend.stats_calls == 2


def test_a_failed_count_is_not_kept() -> None:
    class Flaky(_CountingBackend):
        def stats(self, queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
            if self.stats_calls == 0:
                self.stats_calls += 1
                raise ConnectionError("could not connect to postgresql://taskq:hunter2@db")
            return super().stats(queue)

    backend = Flaky()
    app = create_app(backend, allow_unauthenticated=True, clock=_FakeClock())
    with TestClient(app, raise_server_exceptions=False) as client:
        failed = client.get("/metrics")
        retried = client.get("/metrics")  # the clock has not moved: nothing was cached
    assert failed.status_code == 500
    assert "hunter2" not in failed.text
    assert retried.status_code == 200
    assert backend.stats_calls == 2


def test_a_failed_recount_does_not_serve_the_old_count_and_the_next_scrape_retries() -> None:
    clock = _FakeClock()
    backend = _CountingBackend()
    backend.enqueue(Job(task="t", queue="q"))
    failing = False
    real_stats = backend.stats

    def stats(queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
        if failing:
            raise ConnectionError("database is down")
        return real_stats(queue)

    backend.stats = stats  # type: ignore[method-assign]
    app = create_app(backend, allow_unauthenticated=True, stats_cache_seconds=10, clock=clock)
    with TestClient(app, raise_server_exceptions=False) as client:
        assert _queued(client.get("/metrics").text, "q") == 1
        failing = True
        clock.now += 10  # the count has expired and the database is down
        assert client.get("/metrics").status_code == 500  # not the count of 10 s ago
        failing = False
        assert _queued(client.get("/metrics").text, "q") == 1  # counted again at once


def test_concurrent_scrapes_of_an_expired_count_make_one_call() -> None:
    """While one request counts, the others wait for its answer instead of counting too."""
    entered, second_call, release = threading.Event(), threading.Event(), threading.Event()
    calls = 0

    class Blocking(InMemoryBackend):
        def stats(self, queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
            nonlocal calls
            calls += 1
            if calls > 1:
                second_call.set()  # only reached if the lock did not hold the others back
            entered.set()
            assert release.wait(10)  # bounded, so a failing run cannot hang the suite
            return super().stats(queue)

    app = create_app(Blocking(), allow_unauthenticated=True, clock=_FakeClock())
    with TestClient(app) as client, ThreadPoolExecutor(max_workers=8) as pool:
        scrapes = [pool.submit(client.get, "/metrics") for _ in range(8)]
        assert entered.wait(10)
        # A second call would come at once, from a request that did not wait. Waiting
        # for something that must not happen has to end by timeout; 0.5 s is long
        # enough for seven requests to have started, and a pass is never a false alarm.
        assert not second_call.wait(0.5)
        release.set()
        responses = [scrape.result(10) for scrape in scrapes]

    assert [response.status_code for response in responses] == [200] * 8
    assert {response.text for response in responses} == {HEADER}
    assert calls == 1


# The setting


@pytest.mark.parametrize("seconds", [0, 0.5, 10, 3600.0])
def test_a_finite_interval_of_zero_or_more_is_accepted(seconds: float) -> None:
    create_app(InMemoryBackend(), allow_unauthenticated=True, stats_cache_seconds=seconds)


@pytest.mark.parametrize(
    "seconds", [-1, -0.001, math.inf, -math.inf, math.nan, 10**400, True, "10", None]
)
def test_any_other_interval_is_refused_at_startup(seconds: Any) -> None:
    with pytest.raises(ValueError, match="stats_cache_seconds"):
        create_app(InMemoryBackend(), allow_unauthenticated=True, stats_cache_seconds=seconds)
