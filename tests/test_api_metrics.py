"""`GET /metrics` on the admin HTTP API (DECISIONS.md D041).

Tests that take the `backend` fixture run against the in-memory backend and
Postgres; the rest need no database. The cache is driven by a fake clock, so
nothing here sleeps.
"""

from __future__ import annotations

import math
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi.testclient import TestClient

from taskq import Backend, InMemoryBackend, Job, JobStatus, RateLimit
from taskq.api import STATS_CACHE_SECONDS, create_app

TOKEN = "s3cret-Token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
JOBS_HEADER = (
    "# HELP taskq_jobs Jobs by queue and status, as of the last count.\n# TYPE taskq_jobs gauge\n"
)
AGE_HEADER = (
    "# HELP taskq_oldest_due_age_seconds Seconds the oldest due job of the queue has been due, "
    "as of the last count; 0 if none is due.\n"
    "# TYPE taskq_oldest_due_age_seconds gauge\n"
)
# The page of an empty database: both families, no series.
HEADER = JOBS_HEADER + AGE_HEADER


class _FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class _CountingBackend(InMemoryBackend):
    """Counts `stats()` calls (each reads the whole jobs table on Postgres, D029) and age probes."""

    def __init__(self) -> None:
        super().__init__()
        self.stats_calls = 0
        self.age_calls: list[str] = []  # the queue of each `oldest_due_age` call

    def stats(self, queue: str | None = None) -> dict[str, dict[JobStatus, int]]:
        self.stats_calls += 1
        return super().stats(queue)

    def oldest_due_age(self, queue: str, now: datetime | None = None) -> timedelta | None:
        self.age_calls.append(queue)
        return super().oldest_due_age(queue, now)


def _client(backend: Backend, **options: Any) -> TestClient:
    return TestClient(create_app(backend, allow_unauthenticated=True, **options))


def _queued(text: str, queue: str) -> int:
    """The `queued` count of `queue` in a scrape."""
    prefix = f'taskq_jobs{{queue="{queue}",status="queued"}} '
    (line,) = (line for line in text.splitlines() if line.startswith(prefix))
    return int(line.removeprefix(prefix))


def _samples(text: str) -> list[str]:
    return [line for line in text.splitlines() if not line.startswith("#")]


def _age(text: str, queue: str) -> float:
    """The `taskq_oldest_due_age_seconds` of `queue` in a scrape."""
    prefix = f'taskq_oldest_due_age_seconds{{queue="{queue}"}} '
    (line,) = (line for line in text.splitlines() if line.startswith(prefix))
    return float(line.removeprefix(prefix))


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
    # Not due for a day, so its age is exactly 0 (a job that is due has an age that grows).
    backend.enqueue(Job(task="send", queue="sms", run_at=datetime.now(UTC) + timedelta(days=1)))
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
    assert response.text == (
        JOBS_HEADER + 'taskq_jobs{queue="mail",status="queued"} 0\n'
        'taskq_jobs{queue="mail",status="running"} 3\n'
        'taskq_jobs{queue="mail",status="succeeded"} 1\n'
        'taskq_jobs{queue="mail",status="dead"} 1\n'
        'taskq_jobs{queue="sms",status="queued"} 1\n'
        'taskq_jobs{queue="sms",status="running"} 0\n'
        'taskq_jobs{queue="sms",status="succeeded"} 0\n'
        'taskq_jobs{queue="sms",status="dead"} 0\n'
        + AGE_HEADER
        + 'taskq_oldest_due_age_seconds{queue="mail"} 0.0\n'
        'taskq_oldest_due_age_seconds{queue="sms"} 0.0\n'
    )


def test_a_queue_name_with_a_quote_a_backslash_and_a_line_feed_is_escaped(backend: Backend) -> None:
    backend.enqueue(Job(task="t", queue='a"b\\c\nd'))
    with _client(backend) as client:
        text = client.get("/metrics").text

    # Backslash, quote and line feed, each as the format escapes it.
    assert _samples(text)[0] == 'taskq_jobs{queue="a\\"b\\\\c\\nd",status="queued"} 1'
    # The line feed did not start a new line: the four counts and the age are whole lines.
    samples = _samples(text)
    assert len(samples) == 5
    assert all(line.startswith("taskq_jobs{") for line in samples[:4])
    assert samples[4].startswith('taskq_oldest_due_age_seconds{queue="a\\"b\\\\c\\nd"} ')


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

        def oldest_due_age(self, queue: str, now: datetime | None = None) -> timedelta | None:
            # The real one refuses a name it cannot store (D044); a backend that raised here
            # would fail the whole scrape with a 500, like any other failed probe.
            return None

    with _client(Odd()) as client:
        response = client.get("/metrics")

    assert response.status_code == 200
    assert 'taskq_jobs{queue="ok",status="dead"} 1' in response.text
    assert _age(response.text, "ok") == 0.0


# Authentication (D023)


def test_metrics_needs_the_token_and_a_refused_scrape_does_not_count_jobs() -> None:
    backend = _CountingBackend()
    with TestClient(create_app(backend, token=TOKEN)) as client:
        assert client.get("/metrics").status_code == 401
        assert client.get("/metrics", headers={"Authorization": "Bearer nope"}).status_code == 401
        assert backend.stats_calls == 0 and backend.age_calls == []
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


# The age of the oldest due job (D046)


def test_the_age_of_the_oldest_due_job_is_a_series_for_each_queue(backend: Backend) -> None:
    now = datetime.now(UTC)
    # "late": the oldest due job is not the newest, nor the highest priority.
    backend.enqueue(Job(task="t", queue="late", run_at=now - timedelta(hours=2)))
    backend.enqueue(Job(task="t", queue="late", run_at=now - timedelta(hours=1), priority=9))
    backend.enqueue(Job(task="t", queue="later", run_at=now + timedelta(days=1)))
    backend.enqueue(Job(task="t", queue="busy", run_at=now - timedelta(hours=3)))
    assert backend.claim("busy") is not None  # running: nothing is waiting there
    backend.set_rate_limit("limit-only", RateLimit(rate=1, burst=1))  # no job: no series

    with _client(backend) as client:
        text = client.get("/metrics").text

    # The time between enqueueing and the scrape is small next to the five minutes allowed.
    assert 7200 <= _age(text, "late") < 7200 + 300
    assert _age(text, "later") == 0.0
    assert _age(text, "busy") == 0.0
    assert "limit-only" not in text
    ages = [line for line in _samples(text) if line.startswith("taskq_oldest_due_age_seconds")]
    assert [line.split('"')[1] for line in ages] == ["busy", "late", "later"]  # name order


def test_ages_are_probed_with_the_counts_and_not_on_every_scrape() -> None:
    backend, clock = _CountingBackend(), _FakeClock()
    backend.enqueue(Job(task="t", queue="a"))
    backend.enqueue(Job(task="t", queue="b"))
    with _client(backend, stats_cache_seconds=10, clock=clock) as client:
        for _ in range(3):
            client.get("/metrics")
        # One count, and one probe per queue it listed, however many scrapes: the names
        # come from that count and are not listed again (D034).
        assert (backend.stats_calls, backend.age_calls) == (1, ["a", "b"])
        clock.now += 10
        client.get("/metrics")
        assert (backend.stats_calls, backend.age_calls) == (2, ["a", "b", "a", "b"])


def test_a_queue_that_is_not_in_the_count_is_not_probed() -> None:
    backend = _CountingBackend()
    backend.set_rate_limit("limit-only", RateLimit(rate=1, burst=1))
    with _client(backend) as client:
        assert client.get("/metrics").text == HEADER
    assert backend.age_calls == []


def test_an_interval_of_zero_probes_the_ages_on_every_scrape() -> None:
    backend = _CountingBackend()
    backend.enqueue(Job(task="t", queue="q"))
    with _client(backend, stats_cache_seconds=0, clock=_FakeClock()) as client:
        client.get("/metrics")
        client.get("/metrics")
    assert backend.age_calls == ["q", "q"]


def test_the_ages_are_as_old_as_the_counts() -> None:
    ages = {"q": timedelta(seconds=5)}

    class Scripted(_CountingBackend):
        def oldest_due_age(self, queue: str, now: datetime | None = None) -> timedelta | None:
            return ages[queue]

    backend, clock = Scripted(), _FakeClock()
    backend.enqueue(Job(task="t", queue="q"))
    with _client(backend, stats_cache_seconds=10, clock=clock) as client:
        assert _age(client.get("/metrics").text, "q") == 5.0
        ages["q"] = timedelta(seconds=99)
        clock.now += 9.9
        assert _age(client.get("/metrics").text, "q") == 5.0  # the reading of 9.9 s ago
        clock.now += 0.1
        assert _age(client.get("/metrics").text, "q") == 99.0


def test_a_failed_age_probe_fails_the_scrape_and_is_not_kept() -> None:
    failing = True

    class Flaky(_CountingBackend):
        def oldest_due_age(self, queue: str, now: datetime | None = None) -> timedelta | None:
            if failing:
                raise ConnectionError("could not connect to postgresql://taskq:hunter2@db")
            return super().oldest_due_age(queue, now)

    backend, clock = Flaky(), _FakeClock()
    backend.enqueue(Job(task="t", queue="q"))
    app = create_app(backend, allow_unauthenticated=True, stats_cache_seconds=10, clock=clock)
    with TestClient(app, raise_server_exceptions=False) as client:
        failed = client.get("/metrics")
        failing = False
        retried = client.get("/metrics")  # the clock has not moved: nothing was kept
        failing = True
        clock.now += 10  # expired, and the probe fails again
        failed_again = client.get("/metrics")  # not the page of 10 s ago
    assert failed.status_code == 500 and "hunter2" not in failed.text
    assert retried.status_code == 200 and _age(retried.text, "q") >= 0.0
    assert failed_again.status_code == 500
    assert backend.stats_calls == 3


def test_concurrent_scrapes_of_an_expired_count_make_one_probe_per_queue() -> None:
    """A slow probe holds the others back too: they wait for it instead of probing."""
    entered, second_probe, release = threading.Event(), threading.Event(), threading.Event()
    probes: list[str] = []

    class SlowProbe(InMemoryBackend):
        def oldest_due_age(self, queue: str, now: datetime | None = None) -> timedelta | None:
            probes.append(queue)
            if len(probes) > 1:
                second_probe.set()  # only reached if a request did not wait for the first
            entered.set()
            assert release.wait(10)  # bounded, so a failing run cannot hang the suite
            return super().oldest_due_age(queue, now)

    backend = SlowProbe()
    backend.enqueue(Job(task="t", queue="only"))
    app = create_app(backend, allow_unauthenticated=True, clock=_FakeClock())
    with TestClient(app) as client, ThreadPoolExecutor(max_workers=8) as pool:
        scrapes = [pool.submit(client.get, "/metrics") for _ in range(8)]
        assert entered.wait(10)
        assert not second_probe.wait(0.5)  # as in the test above: a pass is never a false alarm
        release.set()
        responses = [scrape.result(10) for scrape in scrapes]

    assert [response.status_code for response in responses] == [200] * 8
    assert len({response.text for response in responses}) == 1
    assert probes == ["only"]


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
