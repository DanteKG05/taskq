"""`join_taskq_threads` must cope with a thread that is still being started."""

from __future__ import annotations

import logging
import threading

import pytest
from thread_utils import join_taskq_threads


class FakeThread:
    """Stands in for a thread: `join` raises the not-started error a few times first."""

    def __init__(self, name: str, not_started_joins: int = 0, error: str | None = None) -> None:
        self.name = name
        self.joins = 0
        self._not_started_joins = not_started_joins
        self._error = error

    def join(self, timeout: float | None = None) -> None:
        self.joins += 1
        if self._error is not None:
            raise RuntimeError(self._error)
        if self.joins <= self._not_started_joins:
            raise RuntimeError("cannot join thread before it is started")


def fake_enumerate(monkeypatch: pytest.MonkeyPatch, *threads: FakeThread) -> None:
    monkeypatch.setattr(threading, "enumerate", lambda: list(threads))


def test_a_thread_that_is_still_starting_is_retried_until_it_can_be_joined(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    starting = FakeThread("taskq-worker-0", not_started_joins=3)
    fake_enumerate(monkeypatch, starting)

    with caplog.at_level(logging.WARNING, logger="thread_utils"):
        assert join_taskq_threads(5.0) == [starting]
    assert starting.joins == 4  # three refusals, then the join
    # One record per thread, naming it, so a flaky CI run says which thread was caught.
    assert [r.getMessage() for r in caplog.records if "taskq-worker-0" in r.getMessage()]
    assert len(caplog.records) == 1


def test_only_taskq_threads_are_joined(monkeypatch: pytest.MonkeyPatch) -> None:
    ours = FakeThread("taskq-worker-1")
    other = FakeThread("pytest-timeout")
    fake_enumerate(monkeypatch, other, ours)

    assert join_taskq_threads(5.0) == [ours]
    assert other.joins == 0


def test_a_thread_that_never_starts_is_an_error_after_the_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_enumerate(monkeypatch, FakeThread("taskq-worker-2", not_started_joins=10**9))

    with pytest.raises(RuntimeError, match="before it is started"):
        join_taskq_threads(0.05)


def test_other_join_errors_are_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    broken = FakeThread("taskq-worker-3", error="cannot join current thread")
    fake_enumerate(monkeypatch, broken)

    with pytest.raises(RuntimeError, match="current thread"):
        join_taskq_threads(5.0)
    assert broken.joins == 1


def test_a_real_thread_is_joined() -> None:
    """Smoke test only: the half-started window cannot be produced on demand (see the fakes)."""
    release = threading.Event()
    thread = threading.Thread(target=release.wait, name="taskq-real", daemon=True)
    thread.start()
    release.set()

    assert thread in join_taskq_threads(5.0)
    assert not thread.is_alive()
