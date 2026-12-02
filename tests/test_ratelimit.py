"""Unit tests for the token-bucket arithmetic (taskq.ratelimit, DECISIONS.md D021)."""

from __future__ import annotations

import math
import random
from datetime import UTC, datetime, timedelta, timezone

import pytest

from taskq import RateLimit
from taskq.ratelimit import MAX_BURST, refill, try_take

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
LIMIT = RateLimit(rate=10.0, burst=5)


def after(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


# --- RateLimit validation ---------------------------------------------------


def test_rate_limit_keeps_its_values() -> None:
    limit = RateLimit(rate=0.5, burst=3)
    assert (limit.rate, limit.burst) == (0.5, 3)


@pytest.mark.parametrize("rate", [0, 0.0, -1.0, -1, math.nan, math.inf, -math.inf])
def test_rate_must_be_positive_and_finite(rate: float) -> None:
    with pytest.raises(ValueError, match="rate"):
        RateLimit(rate=rate, burst=1)


@pytest.mark.parametrize("rate", [True, "10", None])
def test_rate_must_be_a_number(rate: object) -> None:
    with pytest.raises(ValueError, match="rate"):
        RateLimit(rate=rate, burst=1)  # type: ignore[arg-type]


@pytest.mark.parametrize("burst", [0, -1, MAX_BURST + 1])
def test_burst_must_be_between_one_and_the_maximum(burst: int) -> None:
    with pytest.raises(ValueError, match="burst"):
        RateLimit(rate=1.0, burst=burst)


@pytest.mark.parametrize("burst", [True, 2.0, "3", None])
def test_burst_must_be_an_integer(burst: object) -> None:
    with pytest.raises(ValueError, match="burst"):
        RateLimit(rate=1.0, burst=burst)  # type: ignore[arg-type]


def test_the_smallest_and_largest_limits_are_valid() -> None:
    RateLimit(rate=5e-324, burst=1)  # one job per ~10**300 years, but valid
    RateLimit(rate=1e300, burst=MAX_BURST)


def test_rate_limit_is_frozen_and_hashable() -> None:
    limit = RateLimit(rate=1.0, burst=1)
    with pytest.raises(AttributeError):
        limit.rate = 2.0  # type: ignore[misc]
    assert limit == RateLimit(rate=1.0, burst=1)
    assert len({limit, RateLimit(rate=1.0, burst=1)}) == 1


# --- refill -------------------------------------------------------------------


def test_refill_adds_rate_times_elapsed() -> None:
    assert refill(0.0, T0, after(0.25), LIMIT) == pytest.approx(2.5)
    assert refill(1.5, T0, after(0.1), LIMIT) == pytest.approx(2.5)


def test_refill_with_no_time_elapsed_changes_nothing() -> None:
    assert refill(2.5, T0, T0, LIMIT) == 2.5


def test_refill_is_capped_at_burst() -> None:
    assert refill(0.0, T0, after(0.5), LIMIT) == 5.0  # exactly full
    assert refill(0.0, T0, after(3600), LIMIT) == 5.0
    assert refill(4.9, T0, after(1), LIMIT) == 5.0


def test_refill_cuts_a_bucket_that_holds_more_than_the_new_burst() -> None:
    # The limit was lowered while the bucket held 50 tokens.
    assert refill(50.0, T0, T0, LIMIT) == 5.0


def test_refill_is_exact_to_the_microsecond() -> None:
    limit = RateLimit(rate=1.0, burst=10)
    assert refill(0.0, T0, T0 + timedelta(microseconds=1), limit) == pytest.approx(1e-6)
    assert refill(0.0, T0, T0 + timedelta(days=3, microseconds=1), limit) == 10.0


def test_a_clock_that_moves_backwards_does_not_mint_tokens() -> None:
    assert refill(2.0, after(10), after(5), LIMIT) == 2.0
    assert refill(0.0, after(10), T0, LIMIT) == 0.0


def test_a_backwards_step_does_not_double_count_time_once_last_is_kept() -> None:
    # The caller stores max(last, now), so the second of "5 s" is counted once:
    # at t=10 the bucket is full of what accrued up to t=10, and the later,
    # earlier-stamped call (t=8) adds nothing and moves nothing back.
    limit = RateLimit(rate=1.0, burst=100)
    tokens, last = 0.0, T0
    for stamp in (10, 8, 12):
        now = after(stamp)
        tokens = refill(tokens, last, now, limit)
        last = max(last, now)
    assert tokens == pytest.approx(12.0)  # 12 seconds of real time, counted once


def test_refill_works_across_time_zones_and_dst_offsets() -> None:
    plus9 = timezone(timedelta(hours=9))
    now = T0.astimezone(plus9) + timedelta(seconds=1)
    assert refill(0.0, T0, now, LIMIT) == pytest.approx(5.0)  # 10/s, capped at 5
    assert refill(0.0, T0, now, RateLimit(rate=2.0, burst=5)) == pytest.approx(2.0)


def test_refill_rejects_naive_datetimes() -> None:
    naive = datetime(2026, 1, 1, 12, 0, 0)
    with pytest.raises(ValueError, match="last"):
        refill(0.0, naive, T0, LIMIT)
    with pytest.raises(ValueError, match="now"):
        refill(0.0, T0, naive, LIMIT)


@pytest.mark.parametrize("tokens", [-0.5, -1.0, math.nan, math.inf])
def test_refill_rejects_a_bucket_that_cannot_exist(tokens: float) -> None:
    with pytest.raises(ValueError, match="tokens"):
        refill(tokens, T0, after(1), LIMIT)


def test_refill_with_a_huge_rate_or_gap_stays_finite_and_capped() -> None:
    fast = RateLimit(rate=1e308, burst=7)
    assert refill(0.0, T0, T0 + timedelta(days=365 * 1000), fast) == 7.0
    assert refill(0.0, T0, T0, fast) == 0.0  # 1e308 * 0 is 0, not NaN


# --- try_take ------------------------------------------------------------------


def test_try_take_spends_one_token() -> None:
    assert try_take(5.0, LIMIT) == (True, 4.0)
    assert try_take(1.0, LIMIT) == (True, 0.0)
    assert try_take(2.75, LIMIT) == (True, 1.75)


def test_try_take_on_an_empty_bucket_is_refused_and_changes_nothing() -> None:
    assert try_take(0.0, LIMIT) == (False, 0.0)


def test_try_take_keeps_a_partial_token() -> None:
    assert try_take(0.999, LIMIT) == (False, 0.999)


def test_the_bucket_never_goes_negative() -> None:
    tokens = 3.0
    for _ in range(20):
        _, tokens = try_take(tokens, LIMIT)
        assert tokens >= 0.0
    assert tokens == 0.0


def test_try_take_cuts_a_bucket_that_holds_more_than_burst() -> None:
    assert try_take(50.0, LIMIT) == (True, 4.0)  # capped to 5, then one taken


@pytest.mark.parametrize("tokens", [-1.0, math.nan, math.inf])
def test_try_take_rejects_a_bucket_that_cannot_exist(tokens: float) -> None:
    with pytest.raises(ValueError, match="tokens"):
        try_take(tokens, LIMIT)


# --- the two together ---------------------------------------------------------


def test_a_full_bucket_grants_burst_jobs_at_once_then_rate_per_second() -> None:
    limit = RateLimit(rate=2.0, burst=3)
    tokens, last = float(limit.burst), T0
    granted_at_t0 = 0
    while True:
        ok, tokens = try_take(refill(tokens, last, T0, limit), limit)
        if not ok:
            break
        granted_at_t0 += 1
    assert granted_at_t0 == 3
    # Half a second later, one token has accrued (rate 2/s), not two.
    now = after(0.5)
    tokens = refill(tokens, last, now, limit)
    last = now
    assert try_take(tokens, limit) == (True, pytest.approx(0.0))


def test_polling_faster_than_the_rate_does_not_lose_tokens() -> None:
    # Many tiny refills add up to the same as one big one (up to float rounding),
    # so a busy worker polling every millisecond is not slower than an idle one.
    limit = RateLimit(rate=3.0, burst=1000)
    tokens, last = 0.0, T0
    for ms in range(1, 2001):
        now = T0 + timedelta(milliseconds=ms)
        tokens = refill(tokens, last, now, limit)
        last = now
    assert tokens == pytest.approx(6.0)
    assert tokens == pytest.approx(refill(0.0, T0, after(2), limit))


@pytest.mark.parametrize("seed", range(20))
def test_grants_never_exceed_burst_plus_rate_times_elapsed(seed: int) -> None:
    rng = random.Random(seed)
    limit = RateLimit(rate=rng.choice([0.1, 1.0, 7.5, 250.0]), burst=rng.randint(1, 20))
    tokens, last = float(limit.burst), T0
    now = T0
    granted = 0
    for _ in range(2000):
        # Mostly forward in uneven steps (including zero), sometimes a step back.
        step = rng.choice([0.0, 0.0001, 0.01, 0.2, 1.0, 5.0, -0.5, -3.0])
        now = now + timedelta(seconds=step)
        tokens = refill(tokens, last, now, limit)
        last = max(last, now)
        for _ in range(rng.randint(0, 4)):
            ok, tokens = try_take(tokens, limit)
            granted += ok
            assert 0.0 <= tokens <= limit.burst
        # The bound holds at every point, measured to the latest time seen.
        elapsed = (last - T0).total_seconds()
        assert granted <= limit.burst + limit.rate * elapsed + 1e-6


def test_grants_over_a_long_run_are_close_to_the_bound_not_far_below() -> None:
    # The property above would hold for a limiter that grants nothing. A caller
    # that always asks for more than is available gets (almost) all it is owed.
    limit = RateLimit(rate=4.0, burst=10)
    tokens, last = float(limit.burst), T0
    granted = 0
    for ms in range(0, 60_001, 50):
        now = T0 + timedelta(milliseconds=ms)
        tokens = refill(tokens, last, now, limit)
        last = now
        while True:
            ok, tokens = try_take(tokens, limit)
            if not ok:
                break
            granted += 1
    owed = limit.burst + limit.rate * 60
    assert owed - 1 <= granted <= owed + 1e-6
