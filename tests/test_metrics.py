"""`AttemptMetrics`: counts and duration sums, kept safely across threads (D033).

Durations are given in the `AttemptResult`s, so nothing here measures time or
sleeps. Every wait a test makes has a timeout, so a regression fails instead of
hanging.
"""

from __future__ import annotations

import contextlib
import sys
import threading
import uuid
from collections import Counter
from collections.abc import Iterator

import pytest
from thread_utils import join_taskq_threads

from taskq import (
    AttemptMetrics,
    AttemptResult,
    AttemptTotals,
    Backend,
    Job,
    Outcome,
    TaskRegistry,
    Worker,
    WorkerPool,
)

TIMEOUT = 10.0


def _attempt(
    queue: str = "default",
    task: str = "send",
    outcome: Outcome = "succeeded",
    duration_ms: float = 1.0,
) -> AttemptResult:
    return AttemptResult(
        job_id=uuid.uuid4(),
        queue=queue,
        task=task,
        attempt=1,
        outcome=outcome,
        duration_ms=duration_ms,
        error=None,
    )


def test_a_new_instance_has_nothing_to_report() -> None:
    assert AttemptMetrics().snapshot() == []


def test_attempts_are_counted_and_durations_summed_per_queue_task_and_outcome() -> None:
    metrics = AttemptMetrics()

    metrics(_attempt(duration_ms=10.0))
    metrics(_attempt(duration_ms=2.5))
    metrics(_attempt(outcome="retrying", duration_ms=4.0))
    metrics(_attempt(task="resize", duration_ms=7.0))
    metrics(_attempt(queue="mail", duration_ms=0.5))

    assert metrics.snapshot() == [
        AttemptTotals("default", "resize", "succeeded", 1, 7.0),
        AttemptTotals("default", "send", "retrying", 1, 4.0),
        AttemptTotals("default", "send", "succeeded", 2, 12.5),
        AttemptTotals("mail", "send", "succeeded", 1, 0.5),
    ]


def test_every_outcome_is_counted_under_its_own_name() -> None:
    metrics = AttemptMetrics()
    outcomes: list[Outcome] = ["succeeded", "retrying", "dead", "claim_lost"]

    for outcome in outcomes:
        metrics(_attempt(outcome=outcome))

    assert sorted(totals.outcome for totals in metrics.snapshot()) == sorted(outcomes)


def test_an_attempt_that_took_no_time_is_still_counted() -> None:
    metrics = AttemptMetrics()

    metrics(_attempt(duration_ms=0.0))

    assert metrics.snapshot() == [AttemptTotals("default", "send", "succeeded", 1, 0.0)]


def test_a_snapshot_is_not_changed_by_attempts_reported_after_it() -> None:
    metrics = AttemptMetrics()
    metrics(_attempt(duration_ms=3.0))

    before = metrics.snapshot()
    metrics(_attempt(duration_ms=3.0))
    metrics(_attempt(task="resize"))

    assert before == [AttemptTotals("default", "send", "succeeded", 1, 3.0)]
    assert len(metrics.snapshot()) == 2


def test_the_returned_list_can_be_changed_without_changing_the_metrics() -> None:
    metrics = AttemptMetrics()
    metrics(_attempt())

    metrics.snapshot().clear()

    assert len(metrics.snapshot()) == 1


class _PausingDuration(float):
    """A duration that stops the update it is added in until a second thread is also adding one.

    `AttemptMetrics.__call__` adds the duration to the stored total between reading the
    total and writing it back. Pausing there makes the unlucky interleaving certain:
    without a lock both threads read the same old total. With the lock the second
    thread cannot get in, the rendezvous times out and each update goes ahead alone.
    """

    def __init__(self, value: float) -> None:
        super().__init__()
        self.rendezvous: threading.Barrier | None = None

    def __radd__(self, other: float) -> float:
        assert self.rendezvous is not None
        with contextlib.suppress(threading.BrokenBarrierError):
            self.rendezvous.wait()
        return float(other) + float(self)


def test_two_updates_to_the_same_total_cannot_overlap() -> None:
    metrics = AttemptMetrics()
    # Only reached on the correct path, where the first thread waits in vain for the second.
    rendezvous = threading.Barrier(2, timeout=0.5)
    start = threading.Barrier(2, timeout=TIMEOUT)

    def report() -> None:
        duration = _PausingDuration(1.0)
        duration.rendezvous = rendezvous
        start.wait()
        metrics(_attempt(duration_ms=duration))

    threads = [threading.Thread(target=report) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(TIMEOUT)
        assert not thread.is_alive()

    assert metrics.snapshot() == [AttemptTotals("default", "send", "succeeded", 2, 2.0)]


@pytest.fixture
def frequent_thread_switches() -> Iterator[None]:
    """Make the interpreter switch threads about every microsecond, to give a race a chance."""
    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        yield
    finally:
        sys.setswitchinterval(interval)


@pytest.mark.usefixtures("frequent_thread_switches")
def test_snapshots_taken_while_threads_report_are_consistent_and_the_totals_exact() -> None:
    # A probe, not a proof: the overlap of two updates is forced by the test above.
    threads_n, per_thread = 8, 2000
    keys = [("q1", "a"), ("q1", "b"), ("q2", "a")]
    metrics = AttemptMetrics()
    start = threading.Barrier(threads_n + 1, timeout=TIMEOUT)
    done = threading.Event()
    torn: list[AttemptTotals] = []

    def report(offset: int) -> None:
        start.wait()
        for i in range(per_thread):
            queue, task = keys[(offset + i) % len(keys)]
            # Every attempt takes 1 ms, so a total whose count and duration come
            # from different updates does not add up.
            metrics(_attempt(queue=queue, task=task, duration_ms=1.0))

    def read() -> None:
        start.wait()
        while not done.is_set():
            torn.extend(t for t in metrics.snapshot() if t.duration_ms != t.attempts)

    reporters = [threading.Thread(target=report, args=(n,)) for n in range(threads_n)]
    reader = threading.Thread(target=read)
    for thread in [*reporters, reader]:
        thread.start()
    for thread in reporters:
        thread.join(TIMEOUT)
        assert not thread.is_alive()
    done.set()
    reader.join(TIMEOUT)
    assert not reader.is_alive()

    assert torn == []
    expected = Counter(
        keys[(offset + i) % len(keys)] for offset in range(threads_n) for i in range(per_thread)
    )
    totals = metrics.snapshot()
    assert {(t.queue, t.task): t.attempts for t in totals} == dict(expected)
    assert {(t.queue, t.task): t.duration_ms for t in totals} == {
        key: float(count) for key, count in expected.items()
    }


def test_a_worker_reports_each_outcome_to_the_metrics(backend: Backend) -> None:
    registry = TaskRegistry()
    registry.register("ok", lambda job: None)

    @registry.task("boom")
    def boom(job: Job) -> None:
        raise ValueError("bad input")

    metrics = AttemptMetrics()
    backend.enqueue(Job(task="ok", queue="q1"))
    backend.enqueue(Job(task="boom", queue="q1", max_attempts=1))
    worker = Worker(backend, registry, queue="q1", observer=metrics)

    assert worker.run_once() is True
    assert worker.run_once() is True

    assert [(t.task, t.outcome, t.attempts) for t in metrics.snapshot()] == [
        ("boom", "dead", 1),
        ("ok", "succeeded", 1),
    ]
    assert all(t.queue == "q1" and t.duration_ms >= 0 for t in metrics.snapshot())


def test_a_pools_workers_share_one_metrics_object(backend: Backend) -> None:
    n = 3
    # The barrier makes every worker run one of the jobs.
    meeting = threading.Barrier(n, timeout=TIMEOUT)
    inside = threading.Semaphore(0)
    registry = TaskRegistry()

    @registry.task("meet")
    def meet(job: Job) -> None:
        meeting.wait()
        inside.release()

    metrics = AttemptMetrics()
    for _ in range(n):
        backend.enqueue(Job(task="meet"))
    pool = WorkerPool(backend, registry, workers=n, observer=metrics)
    runner = threading.Thread(target=pool.run)
    runner.start()
    try:
        for _ in range(n):
            assert inside.acquire(timeout=TIMEOUT), "the workers never ran jobs together"
    finally:
        # A graceful stop lets the jobs in flight finish, and be reported, first.
        pool.stop()
        runner.join(TIMEOUT)
        assert not runner.is_alive()
        for thread in join_taskq_threads(TIMEOUT):
            assert not thread.is_alive()

    [totals] = metrics.snapshot()
    assert (totals.queue, totals.task, totals.outcome, totals.attempts) == (
        "default",
        "meet",
        "succeeded",
        n,
    )
    assert totals.duration_ms >= 0
