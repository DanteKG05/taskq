"""Unit tests for the token-bucket arithmetic (taskq.ratelimit, DECISIONS.md D021)."""

from __future__ import annotations

import math
import random
from datetime import UTC, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from taskq import RateLimit
from taskq.ratelimit import MAX_BURST, advance, change_limit, refill, token_due_at, try_take

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
NEW_YORK = ZoneInfo("America/New_York")
LIMIT = RateLimit(rate=10.0, burst=5)


def after(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


# --- RateLimit validation ---------------------------------------------------


def test_rate_limit_keeps_its_values() -> None:
    limit = RateLimit(rate=0.5, burst=3)
    assert (limit.rate, limit.burst) == (0.5, 3)


@pytest.mark.parametrize(
    "rate", [0, 0.0, -1.0, -1, math.nan, math.inf, -math.inf, 10**400, -(10**400)]
)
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
    RateLimit(rate=5e-324, burst=1)  # effectively never refills, but valid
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
    # Calls stamped 10 s, 8 s and 12 s after T0, in that order. 12 s of real time
    # passed, so the bucket gains 12 tokens, because `advance` keeps `last` at 10 s
    # through the call stamped 8 s. Storing `now` instead moves `last` back to 8 s,
    # and the stretch from 8 s to 10 s is then counted a second time: 14 tokens.
    limit = RateLimit(rate=1.0, burst=100)

    def run(keep_latest: bool) -> float:
        tokens, last = 0.0, T0
        for stamp in (10, 8, 12):
            now = after(stamp)
            tokens = refill(tokens, last, now, limit)
            last = advance(last, now) if keep_latest else now
        return tokens

    assert run(keep_latest=True) == pytest.approx(12.0)
    assert run(keep_latest=False) == pytest.approx(14.0)  # the bug `advance` prevents


def test_refill_works_across_different_utc_offsets() -> None:
    plus9 = timezone(timedelta(hours=9))
    now = T0.astimezone(plus9) + timedelta(seconds=1)
    assert refill(0.0, T0, now, LIMIT) == pytest.approx(5.0)  # 10/s, capped at 5
    assert refill(0.0, T0, now, RateLimit(rate=2.0, burst=5)) == pytest.approx(2.0)


def test_refill_counts_real_time_across_a_spring_forward_gap() -> None:
    # Both datetimes carry the same ZoneInfo object, as values read back from one
    # Postgres session do. Python subtracts such values as wall-clock readings, which
    # would make the 60 real seconds between 01:59:30 EST and 03:00:30 EDT look like
    # 3660 and mint an hour of tokens.
    limit = RateLimit(rate=1.0, burst=10_000)
    last = datetime(2026, 3, 8, 1, 59, 30, tzinfo=NEW_YORK)
    now = datetime(2026, 3, 8, 3, 0, 30, tzinfo=NEW_YORK)
    assert (now - last).total_seconds() == 3660  # what naive subtraction gives
    assert refill(0.0, last, now, limit) == pytest.approx(60.0)


def test_refill_counts_real_time_across_a_fall_back_fold() -> None:
    # 01:30 happens twice on 2026-11-01 (EDT, then EST): one real hour apart, which
    # naive subtraction reads as zero.
    limit = RateLimit(rate=1.0, burst=10_000)
    first = datetime(2026, 11, 1, 1, 30, tzinfo=NEW_YORK, fold=0)
    second = datetime(2026, 11, 1, 1, 30, tzinfo=NEW_YORK, fold=1)
    assert (second - first).total_seconds() == 0  # what naive subtraction gives
    assert refill(0.0, first, second, limit) == pytest.approx(3600.0)
    # And the reverse order is a clock that stepped back: nothing is minted.
    assert refill(5.0, second, first, limit) == 5.0


def test_refill_rejects_naive_datetimes() -> None:
    naive = datetime(2026, 1, 1, 12, 0, 0)
    with pytest.raises(ValueError, match="last"):
        refill(0.0, naive, T0, LIMIT)
    with pytest.raises(ValueError, match="now"):
        refill(0.0, T0, naive, LIMIT)


@pytest.mark.parametrize("tokens", [-0.5, -1.0, math.nan, math.inf, 10**400, True, "1", None])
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
    # The whole-token boundary is exact: the largest float below 1 is not a token.
    just_under_one = math.nextafter(1.0, 0.0)
    assert try_take(just_under_one, LIMIT) == (False, just_under_one)
    assert try_take(1.0, LIMIT) == (True, 0.0)


def test_the_bucket_never_goes_negative() -> None:
    tokens = 3.0
    for _ in range(20):
        _, tokens = try_take(tokens, LIMIT)
        assert tokens >= 0.0
    assert tokens == 0.0


def test_try_take_cuts_a_bucket_that_holds_more_than_burst() -> None:
    assert try_take(50.0, LIMIT) == (True, 4.0)  # capped to 5, then one taken


@pytest.mark.parametrize("tokens", [-1.0, math.nan, math.inf, 10**400, True, "1", None])
def test_try_take_rejects_a_bucket_that_cannot_exist(tokens: float) -> None:
    with pytest.raises(ValueError, match="tokens"):
        try_take(tokens, LIMIT)


# --- advance --------------------------------------------------------------------


def test_advance_keeps_the_later_instant() -> None:
    assert advance(T0, after(5)) == after(5)
    assert advance(after(5), T0) == after(5)  # the clock stepped back: keep `last`
    assert advance(T0, T0) == T0


def test_advance_compares_instants_not_wall_clock_readings() -> None:
    # Same ZoneInfo on both: 01:30 (fold=1) is an hour after 01:30 (fold=0), though
    # the two compare equal as wall-clock readings; 03:00 EDT is only a minute after
    # 01:59 EST on the same morning, though it reads an hour and a minute later.
    first = datetime(2026, 11, 1, 1, 30, tzinfo=NEW_YORK, fold=0)
    second = datetime(2026, 11, 1, 1, 30, tzinfo=NEW_YORK, fold=1)
    assert advance(first, second) == second.astimezone(UTC)
    assert advance(second, first) == second.astimezone(UTC)
    before = datetime(2026, 3, 8, 1, 59, 30, tzinfo=NEW_YORK)
    after_gap = datetime(2026, 3, 8, 3, 0, 30, tzinfo=NEW_YORK)
    assert advance(before, after_gap) == after_gap.astimezone(UTC)


def test_advance_returns_utc() -> None:
    plus9 = timezone(timedelta(hours=9))
    result = advance(T0, T0.astimezone(plus9) + timedelta(seconds=1))
    assert result == after(1)
    assert result.utcoffset() == timedelta(0)


def test_advance_rejects_naive_datetimes() -> None:
    naive = datetime(2026, 1, 1, 12, 0, 0)
    with pytest.raises(ValueError, match="last"):
        advance(naive, T0)
    with pytest.raises(ValueError, match="now"):
        advance(T0, naive)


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


@pytest.mark.parametrize("zone", [UTC, NEW_YORK], ids=["utc", "new-york-spring-forward"])
@pytest.mark.parametrize("seed", range(20))
def test_grants_never_exceed_burst_plus_rate_times_elapsed(seed: int, zone: ZoneInfo) -> None:
    # `zone` is the time zone of the clock the bucket sees. The New York run starts
    # two minutes before the 2026-03-08 spring-forward, so some runs cross the gap
    # with every datetime sharing one ZoneInfo, where wall-clock arithmetic is wrong.
    rng = random.Random(seed)
    limit = RateLimit(rate=rng.choice([0.1, 1.0, 7.5, 250.0]), burst=rng.randint(1, 20))
    start = datetime(2026, 3, 8, 6, 58, tzinfo=UTC)  # 01:58 in New York
    real_now = start  # the true instant, as the random walk below moves it
    tokens, last = float(limit.burst), start.astimezone(zone)
    granted = 0
    checkpoints: list[tuple[datetime, int]] = []  # (last, granted) after earlier steps
    for i in range(2000):
        # Mostly forward in uneven steps (including zero), sometimes a step back.
        real_now += timedelta(seconds=rng.choice([0.0, 0.0001, 0.01, 0.2, 1.0, 5.0, -0.5, -3.0]))
        now = real_now.astimezone(zone)
        tokens = refill(tokens, last, now, limit)
        # Stored and read back in the session's zone, as a timestamptz column would be.
        last = advance(last, now).astimezone(zone)
        for _ in range(rng.randint(0, 4)):
            ok, tokens = try_take(tokens, limit)
            granted += ok
            assert 0.0 <= tokens <= limit.burst
        # The bound holds at every point, measured to the latest time seen...
        elapsed = (last - start).total_seconds()
        assert granted <= limit.burst + limit.rate * elapsed + 1e-6
        # ...and for a window that starts at an earlier point, not only at the start.
        if i % 40 == 0:
            checkpoints.append((last, granted))
        for window_start, granted_then in checkpoints:
            window = (last - window_start).total_seconds()
            assert granted - granted_then <= limit.burst + limit.rate * window + 1e-6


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


# --- change_limit ---------------------------------------------------------------


def test_change_limit_settles_at_the_old_limit_before_applying_the_new_one() -> None:
    old, new = RateLimit(rate=1.0, burst=10), RateLimit(rate=100.0, burst=10)
    tokens, last = change_limit(0.0, T0, after(5), old, new)
    assert (tokens, last) == (5.0, after(5))  # not 500 capped to 10


def test_change_limit_cuts_the_bucket_down_to_the_new_burst() -> None:
    old, new = RateLimit(rate=1.0, burst=10), RateLimit(rate=1.0, burst=3)
    assert change_limit(8.0, T0, T0, old, new)[0] == 3.0


def test_change_limit_does_not_top_up_a_raised_limit() -> None:
    old, new = RateLimit(rate=1.0, burst=2), RateLimit(rate=1.0, burst=10)
    assert change_limit(0.5, T0, T0, old, new)[0] == 0.5


def test_change_limit_to_the_same_limit_is_a_refill() -> None:
    assert change_limit(1.0, T0, after(2), LIMIT, LIMIT) == (
        refill(1.0, T0, after(2), LIMIT),
        after(2),
    )


def test_change_limit_keeps_the_later_last_when_the_clock_steps_back() -> None:
    tokens, last = change_limit(2.0, after(10), T0, LIMIT, LIMIT)
    assert (tokens, last) == (2.0, after(10))


def test_change_limit_rejects_naive_datetimes() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        change_limit(1.0, T0, datetime(2026, 1, 1), LIMIT, LIMIT)


# --- token_due_at -------------------------------------------------------------


def test_token_due_at_is_when_the_missing_part_has_accrued() -> None:
    assert token_due_at(0.0, T0, LIMIT) == after(0.1)
    assert token_due_at(0.75, T0, LIMIT) == after(0.025)


def test_token_due_at_with_a_token_already_held_is_last() -> None:
    assert token_due_at(1.0, after(3), LIMIT) == after(3)
    assert token_due_at(5.0, after(3), LIMIT) == after(3)


def test_token_due_at_is_granted_then_and_not_before() -> None:
    rng = random.Random(28)
    for _ in range(2000):
        limit = RateLimit(rate=10 ** rng.uniform(-6, 5), burst=rng.randint(1, 100))
        tokens = rng.random()
        last = after(rng.uniform(0, 1e6))

        due = token_due_at(tokens, last, limit)

        assert try_take(refill(tokens, last, due, limit), limit)[0]
        # Minimal to within the microsecond the result is rounded to.
        early = due - timedelta(microseconds=2)
        if early >= last:
            assert not try_take(refill(tokens, last, early, limit), limit)[0]


@pytest.mark.parametrize("rate", [1e-9, 1e-12, 1e-300, 5e-324])
def test_token_due_at_for_a_tiny_rate_does_not_overflow(rate: float) -> None:
    limit = RateLimit(rate=rate, burst=1)
    due = token_due_at(0.0, T0, limit)
    assert due > T0 + timedelta(days=365 * 30)
    assert due == datetime.max.replace(tzinfo=UTC) or refill(0.0, T0, due, limit) >= 1.0


def test_token_due_at_for_a_huge_rate_is_a_microsecond_later() -> None:
    assert token_due_at(0.0, T0, RateLimit(rate=1e300, burst=1)) == after(1e-6)


def test_token_due_at_counts_real_time_across_a_dst_change() -> None:
    # 01:59:59 in New York, one second before the clocks jump to 03:00.
    last = datetime(2026, 3, 8, 1, 59, 59, tzinfo=NEW_YORK)
    due = token_due_at(0.0, last, RateLimit(rate=0.5, burst=1))
    assert due == datetime(2026, 3, 8, 7, 0, 1, tzinfo=UTC)
    assert due.tzinfo is UTC


def test_token_due_at_rejects_bad_arguments() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        token_due_at(0.0, datetime(2026, 1, 1), LIMIT)
    with pytest.raises(ValueError, match="tokens"):
        token_due_at(-1.0, T0, LIMIT)
