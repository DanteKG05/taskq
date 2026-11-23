"""Unit tests for the retry backoff policy (taskq.retry, DECISIONS.md D012)."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

import pytest

from taskq import Backoff

SECOND = timedelta(seconds=1)


def test_ceiling_doubles_per_attempt_then_stops_at_the_cap() -> None:
    backoff = Backoff(base=SECOND, cap=10 * SECOND)
    ceilings = [backoff.ceiling(attempt) for attempt in range(1, 7)]
    assert ceilings == [SECOND, 2 * SECOND, 4 * SECOND, 8 * SECOND, 10 * SECOND, 10 * SECOND]


def test_ceiling_for_a_huge_attempt_is_the_cap() -> None:
    # A naive base * 2 ** (attempt - 1) would overflow timedelta (or float) long
    # before this; max_attempts has no upper bound, so neither does attempt.
    backoff = Backoff(base=SECOND, cap=timedelta(hours=1))
    assert backoff.ceiling(10**9) == timedelta(hours=1)


def test_defaults() -> None:
    backoff = Backoff()
    assert (backoff.ceiling(1), backoff.ceiling(100)) == (SECOND, timedelta(minutes=10))


def test_delay_is_full_jitter_between_zero_and_the_ceiling() -> None:
    backoff = Backoff(base=SECOND, cap=timedelta(minutes=1))
    rng = random.Random(1234)
    for attempt in range(1, 10):
        ceiling = backoff.ceiling(attempt)
        delays = [backoff.delay(attempt, rng=rng) for _ in range(500)]
        assert all(timedelta(0) <= d <= ceiling for d in delays)
        # Full jitter: the delays spread over the whole range, not just near the
        # ceiling ("equal jitter") or at it (no jitter).
        assert min(delays) < ceiling * 0.1
        assert max(delays) > ceiling * 0.9


def test_delay_includes_both_ends() -> None:
    # A one-microsecond ceiling leaves exactly two possible delays.
    backoff = Backoff(base=timedelta(microseconds=1), cap=timedelta(microseconds=1))
    rng = random.Random(0)
    seen = {backoff.delay(1, rng=rng) for _ in range(100)}
    assert seen == {timedelta(0), timedelta(microseconds=1)}


def test_delay_with_the_same_seed_is_reproducible() -> None:
    backoff = Backoff()
    first = [backoff.delay(a, rng=random.Random(42)) for a in range(1, 8)]
    second = [backoff.delay(a, rng=random.Random(42)) for a in range(1, 8)]
    assert first == second


def test_delay_is_whole_microseconds() -> None:
    # Postgres stores timestamptz to the microsecond; a finer delay would make
    # the stored run_at differ from the one the caller computed.
    backoff = Backoff(base=timedelta(milliseconds=1500), cap=timedelta(seconds=7))
    rng = random.Random(7)
    for attempt in range(1, 6):
        delay = backoff.delay(attempt, rng=rng)
        assert delay == timedelta(microseconds=delay // timedelta(microseconds=1))


def test_delay_without_an_rng_uses_the_shared_generator(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[int, int]] = []

    def fake_randint(a: int, b: int) -> int:
        calls.append((a, b))
        return b

    monkeypatch.setattr(random, "randint", fake_randint)
    assert Backoff(base=SECOND, cap=SECOND).delay(3) == SECOND
    assert calls == [(0, 1_000_000)]


def test_retry_at_is_now_plus_the_delay() -> None:
    backoff = Backoff(base=SECOND, cap=timedelta(minutes=1))
    now = datetime(2030, 1, 1, tzinfo=UTC)
    expected = now + backoff.delay(4, rng=random.Random(3))
    assert backoff.retry_at(4, now=now, rng=random.Random(3)) == expected


def test_retry_at_defaults_now_to_the_current_time() -> None:
    backoff = Backoff(base=SECOND, cap=SECOND)
    before = datetime.now(UTC)
    retry_at = backoff.retry_at(1)
    assert before <= retry_at <= datetime.now(UTC) + SECOND


def test_retry_at_rejects_a_naive_now() -> None:
    with pytest.raises(ValueError, match="now must be timezone-aware"):
        Backoff().retry_at(1, now=datetime(2030, 1, 1))


@pytest.mark.parametrize(
    "kwargs",
    [
        {"base": timedelta(0)},
        {"base": -SECOND},
        {"base": 2 * SECOND, "cap": SECOND},
    ],
    ids=["zero_base", "negative_base", "cap_below_base"],
)
def test_invalid_policy_is_rejected(kwargs: dict[str, timedelta]) -> None:
    with pytest.raises(ValueError):
        Backoff(**kwargs)


@pytest.mark.parametrize("attempt", [0, -1])
def test_attempt_must_be_positive(attempt: int) -> None:
    with pytest.raises(ValueError, match="attempt"):
        Backoff().delay(attempt)
    with pytest.raises(ValueError, match="attempt"):
        Backoff().ceiling(attempt)
    with pytest.raises(ValueError, match="attempt"):
        Backoff().retry_at(attempt)
