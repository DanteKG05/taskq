"""`taskq.prometheus`: the text exposition format, escaping included (D036).

The module is pure, so these tests need no database, no clock and no sleeps.
"""

from __future__ import annotations

import random
import re
import uuid
from datetime import timedelta

import pytest

from taskq import AttemptMetrics, AttemptResult, AttemptTotals, JobStatus, Outcome
from taskq.prometheus import (
    MetricFamily,
    Sample,
    _escape_help,
    _escape_label_value,
    _format_value,
    attempt_families,
    job_families,
    oldest_due_age_families,
    render,
)

# A label value or help text with each character the format escapes, and the
# two-character sequences that an escape could be confused with.
NASTY = 'a\\b"c\nd\\n\\"e'


def test_a_family_renders_help_type_and_one_line_per_sample() -> None:
    family = MetricFamily(
        "taskq_jobs",
        "gauge",
        "Jobs by queue and status.",
        [
            Sample({"queue": "mail", "status": "queued"}, 3),
            Sample({"queue": "mail", "status": "dead"}, 0),
        ],
    )

    assert render([family]) == (
        "# HELP taskq_jobs Jobs by queue and status.\n"
        "# TYPE taskq_jobs gauge\n"
        'taskq_jobs{queue="mail",status="queued"} 3\n'
        'taskq_jobs{queue="mail",status="dead"} 0\n'
    )


def test_a_family_with_no_samples_prints_only_help_and_type() -> None:
    assert render([MetricFamily("taskq_x", "counter", "X.")]) == (
        "# HELP taskq_x X.\n# TYPE taskq_x counter\n"
    )


def test_no_families_render_as_the_empty_page() -> None:
    assert render([]) == ""


def test_a_sample_without_labels_has_no_braces() -> None:
    assert render([MetricFamily("taskq_x", "gauge", "X.", [Sample({}, 1.5)])]).splitlines()[-1] == (
        "taskq_x 1.5"
    )


def test_the_output_ends_with_a_newline_and_families_follow_the_given_order() -> None:
    text = render(
        [
            MetricFamily("b_metric", "gauge", "B.", [Sample({}, 1)]),
            MetricFamily("a_metric", "gauge", "A.", [Sample({}, 2)]),
        ]
    )

    assert text.endswith("\n")
    assert [line for line in text.splitlines() if line.startswith("# TYPE")] == [
        "# TYPE b_metric gauge",
        "# TYPE a_metric gauge",
    ]


def test_render_is_deterministic() -> None:
    families = [
        MetricFamily(
            "taskq_x",
            "gauge",
            "X.",
            [Sample({"q": "b"}, 1), Sample({"q": "a"}, 2)],
        )
    ]

    assert render(families) == render(families)


# --- escaping ---


def test_label_values_escape_backslash_quote_and_newline() -> None:
    assert _escape_label_value("a\\b") == "a\\\\b"
    assert _escape_label_value('a"b') == 'a\\"b'
    assert _escape_label_value("a\nb") == "a\\nb"


def test_a_backslash_that_an_escape_adds_is_not_escaped_again() -> None:
    # A literal backslash followed by `n` must not be read back as a newline,
    # and a real newline must not turn into `\\n`.
    assert _escape_label_value("\\n") == "\\\\n"
    assert _escape_label_value("\n") == "\\n"
    assert _escape_label_value('\\"') == '\\\\\\"'


def test_a_label_value_with_every_escaped_character_stays_on_one_line() -> None:
    text = render([MetricFamily("taskq_x", "gauge", "X.", [Sample({"queue": NASTY}, 1)])])

    assert text.splitlines()[-1] == 'taskq_x{queue="a\\\\b\\"c\\nd\\\\n\\\\\\"e"} 1'
    assert len(text.splitlines()) == 3


def test_help_text_escapes_backslash_and_newline_but_not_quotes() -> None:
    assert _escape_help('a\\b\n"c"') == 'a\\\\b\\n"c"'
    text = render([MetricFamily("taskq_x", "gauge", NASTY)])

    # NASTY is a\b"c<LF>d\n\"e: the quotes stay, the backslashes and the line feed are escaped.
    expected = 'a\\\\b"c\\nd\\\\n\\\\"e'
    assert text.splitlines() == [f"# HELP taskq_x {expected}", "# TYPE taskq_x gauge"]


def _unescape_label_value(text: str) -> str:
    """The reverse of `_escape_label_value`, as a scraper reads it (one pass, left to right)."""
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i] == "\\":
            out.append({"\\": "\\", '"': '"', "n": "\n"}[text[i + 1]])
            i += 2
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


_LINE = re.compile(r'taskq_x\{queue="((?:[^"\\]|\\.)*)"\} 1')


def test_random_label_values_survive_a_round_trip_on_one_line() -> None:
    rng = random.Random(20261218)
    alphabet = ["\\", '"', "\n", "n", "a", " ", "{", "}", ",", "=", "é", "😀", "\r", "\t"]
    for _ in range(500):
        value = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 12)))
        text = render([MetricFamily("taskq_x", "gauge", "X.", [Sample({"queue": value}, 1)])])

        lines = text.split("\n")
        # HELP, TYPE, the sample, and the empty string after the final newline.
        assert len(lines) == 4, repr(value)
        match = _LINE.fullmatch(lines[2])
        assert match is not None, repr(value)
        assert _unescape_label_value(match.group(1)) == value


# --- values ---


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (0, "0"),
        (3, "3"),
        (2**60, str(2**60)),
        (1.5, "1.5"),
        (0.0125, "0.0125"),
        (0.0, "0.0"),
        (1e-05, "1e-05"),
        (1e22, "1e+22"),
        (float("inf"), "+Inf"),
        (float("-inf"), "-Inf"),
        (float("nan"), "NaN"),
    ],
)
def test_values_are_written_as_the_format_reads_them(value: float, text: str) -> None:
    assert _format_value(value) == text


# --- validation ---


@pytest.mark.parametrize("name", ["", "1abc", "has space", "dash-ed", "new\nline", "é", "a\n"])
def test_an_invalid_metric_name_is_refused(name: str) -> None:
    with pytest.raises(ValueError, match="metric name"):
        MetricFamily(name, "gauge", "X.")


@pytest.mark.parametrize("name", ["a", "_a", "a:b", "taskq_x2", "A_B"])
def test_valid_metric_names_are_accepted(name: str) -> None:
    assert MetricFamily(name, "gauge", "X.").name == name


@pytest.mark.parametrize("name", ["", "1a", "a-b", "a:b", "__reserved", "new\nline", "é"])
def test_an_invalid_or_reserved_label_name_is_refused(name: str) -> None:
    with pytest.raises(ValueError, match="label name"):
        Sample({name: "v"}, 1)


def test_an_unknown_type_or_empty_help_is_refused() -> None:
    with pytest.raises(ValueError, match="metric type"):
        MetricFamily("taskq_x", "histogram", "X.")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="help"):
        MetricFamily("taskq_x", "gauge", "")


def test_suffixes_belong_to_summaries_only() -> None:
    MetricFamily("taskq_s", "summary", "S.", [Sample({}, 1, "_sum"), Sample({}, 2, "_count")])
    with pytest.raises(ValueError, match="suffix"):
        MetricFamily("taskq_g", "gauge", "G.", [Sample({}, 1, "_sum")])
    with pytest.raises(ValueError, match="suffix"):
        MetricFamily("taskq_s", "summary", "S.", [Sample({}, 1)])
    with pytest.raises(ValueError, match="suffix"):
        MetricFamily("taskq_s", "summary", "S.", [Sample({}, 1, "_bucket")])


def test_two_families_with_one_name_are_refused() -> None:
    family = MetricFamily("taskq_x", "gauge", "X.")

    with pytest.raises(ValueError, match="more than once"):
        render([family, family])


def test_a_sample_keeps_the_labels_it_was_given_and_cannot_be_changed() -> None:
    labels = {"queue": "mail"}
    sample = Sample(labels, 1)

    labels["queue"] = "other"

    assert sample.labels == {"queue": "mail"}
    with pytest.raises(TypeError):
        sample.labels["queue"] = "x"  # type: ignore[index]


def test_a_value_that_is_not_a_number_is_refused_at_construction() -> None:
    for bad in (True, False, None, "1", [1]):
        with pytest.raises(TypeError, match="sample value"):
            Sample({}, bad)  # type: ignore[arg-type]


def test_a_label_value_that_is_not_a_string_is_refused_at_construction() -> None:
    with pytest.raises(TypeError, match="queue"):
        Sample({"queue": 1}, 1)  # type: ignore[dict-item]
    with pytest.raises(TypeError, match="queue"):
        Sample({"queue": None}, 1)  # type: ignore[dict-item]


def test_a_summary_name_collides_with_a_family_named_like_its_samples() -> None:
    summary = MetricFamily("taskq_s", "summary", "S.")
    for other in ("taskq_s_sum", "taskq_s_count"):
        with pytest.raises(ValueError, match="more than once"):
            render([summary, MetricFamily(other, "gauge", "G.")])
        with pytest.raises(ValueError, match="more than once"):
            render([MetricFamily(other, "gauge", "G."), summary])
    # A gauge that is not named like a summary's sample is fine, in either order.
    render([summary, MetricFamily("taskq_s_total", "gauge", "G.")])


def test_two_samples_with_the_same_name_and_labels_are_refused() -> None:
    twice = MetricFamily("taskq_x", "gauge", "X.", [Sample({"q": "a"}, 1), Sample({"q": "a"}, 2)])
    with pytest.raises(ValueError, match="two samples"):
        render([twice])

    # Different labels, label order aside, are different series; so are `_sum` and `_count`.
    render([MetricFamily("taskq_x", "gauge", "X.", [Sample({"q": "a"}, 1), Sample({"q": "b"}, 2)])])
    render(
        [MetricFamily("taskq_s", "summary", "S.", [Sample({}, 1, "_sum"), Sample({}, 2, "_count")])]
    )


def test_a_lone_surrogate_is_passed_through_and_fails_only_when_encoded() -> None:
    # D036: the renderer does not change label values, so the caller's encoding decides.
    text = render([MetricFamily("taskq_x", "gauge", "X.", [Sample({"queue": "a\ud800b"}, 1)])])

    assert "a\ud800b" in text
    with pytest.raises(UnicodeEncodeError):
        text.encode("utf-8")
    assert text.encode("utf-8", errors="replace")


# --- AttemptMetrics ---


def _totals(
    queue: str = "default",
    task: str = "send",
    outcome: Outcome = "succeeded",
    attempts: int = 1,
    duration_ms: float = 1.0,
) -> AttemptTotals:
    return AttemptTotals(queue, task, outcome, attempts, duration_ms)


def test_attempts_render_as_a_counter_and_a_duration_summary() -> None:
    text = render(
        attempt_families(
            [
                _totals("mail", "send", "dead", attempts=1, duration_ms=250.0),
                _totals("mail", "send", "succeeded", attempts=3, duration_ms=1500.0),
            ]
        )
    )

    assert text == (
        "# HELP taskq_attempts_total Finished job attempts, by queue, task and outcome.\n"
        "# TYPE taskq_attempts_total counter\n"
        'taskq_attempts_total{queue="mail",task="send",outcome="dead"} 1\n'
        'taskq_attempts_total{queue="mail",task="send",outcome="succeeded"} 3\n'
        "# HELP taskq_attempt_duration_seconds Time the handlers of finished attempts ran,"
        " in seconds, by queue, task and outcome.\n"
        "# TYPE taskq_attempt_duration_seconds summary\n"
        'taskq_attempt_duration_seconds_sum{queue="mail",task="send",outcome="dead"} 0.25\n'
        'taskq_attempt_duration_seconds_count{queue="mail",task="send",outcome="dead"} 1\n'
        'taskq_attempt_duration_seconds_sum{queue="mail",task="send",outcome="succeeded"} 1.5\n'
        'taskq_attempt_duration_seconds_count{queue="mail",task="send",outcome="succeeded"} 3\n'
    )


def test_durations_are_converted_from_milliseconds_to_seconds() -> None:
    (_, durations) = attempt_families([_totals(attempts=4, duration_ms=2500.0)])

    sums = [s.value for s in durations.samples if s.suffix == "_sum"]
    counts = [s.value for s in durations.samples if s.suffix == "_count"]
    assert sums == [2.5]
    assert counts == [4]


def test_before_any_attempt_both_families_are_there_without_samples() -> None:
    assert render(attempt_families([])) == (
        "# HELP taskq_attempts_total Finished job attempts, by queue, task and outcome.\n"
        "# TYPE taskq_attempts_total counter\n"
        "# HELP taskq_attempt_duration_seconds Time the handlers of finished attempts ran,"
        " in seconds, by queue, task and outcome.\n"
        "# TYPE taskq_attempt_duration_seconds summary\n"
    )


def test_attempt_samples_follow_the_order_of_the_snapshot() -> None:
    metrics = AttemptMetrics()
    for queue in ("b", "a"):
        metrics(
            AttemptResult(
                job_id=uuid.uuid4(),
                queue=queue,
                task="t",
                attempt=1,
                outcome="succeeded",
                duration_ms=1.0,
                error=None,
            )
        )

    text = render(attempt_families(metrics.snapshot()))

    queues = re.findall(r'taskq_attempts_total\{queue="(\w+)"', text)
    assert queues == ["a", "b"]


def test_queue_and_task_names_with_special_characters_are_escaped() -> None:
    text = render(attempt_families([_totals(queue=NASTY, task='say "hi"\n')]))

    for line in text.splitlines():
        assert not line.startswith('"'), line
    sample_lines = [line for line in text.splitlines() if line.startswith("taskq_attempts_total{")]
    assert sample_lines == [
        'taskq_attempts_total{queue="a\\\\b\\"c\\nd\\\\n\\\\\\"e",task="say \\"hi\\"\\n",'
        'outcome="succeeded"} 1'
    ]


# --- Backend.stats ---


def _counts(
    queued: int = 0, running: int = 0, succeeded: int = 0, dead: int = 0
) -> dict[JobStatus, int]:
    return {
        JobStatus.QUEUED: queued,
        JobStatus.RUNNING: running,
        JobStatus.SUCCEEDED: succeeded,
        JobStatus.DEAD: dead,
    }


def test_job_counts_render_as_one_gauge_per_queue_and_status() -> None:
    text = render(job_families({"mail": _counts(queued=3, dead=1), "sms": _counts(succeeded=7)}))

    assert text == (
        "# HELP taskq_jobs Jobs by queue and status, as of the last count.\n"
        "# TYPE taskq_jobs gauge\n"
        'taskq_jobs{queue="mail",status="queued"} 3\n'
        'taskq_jobs{queue="mail",status="running"} 0\n'
        'taskq_jobs{queue="mail",status="succeeded"} 0\n'
        'taskq_jobs{queue="mail",status="dead"} 1\n'
        'taskq_jobs{queue="sms",status="queued"} 0\n'
        'taskq_jobs{queue="sms",status="running"} 0\n'
        'taskq_jobs{queue="sms",status="succeeded"} 7\n'
        'taskq_jobs{queue="sms",status="dead"} 0\n'
    )


def test_without_any_jobs_the_family_is_there_without_samples() -> None:
    assert render(job_families({})) == (
        "# HELP taskq_jobs Jobs by queue and status, as of the last count.\n"
        "# TYPE taskq_jobs gauge\n"
    )


def test_a_queue_name_with_special_characters_is_escaped_in_job_counts() -> None:
    text = render(job_families({NASTY: _counts(queued=1)}))

    sample_lines = [line for line in text.splitlines() if line.startswith("taskq_jobs{")]
    assert len(sample_lines) == 4
    assert sample_lines[0] == 'taskq_jobs{queue="a\\\\b\\"c\\nd\\\\n\\\\\\"e",status="queued"} 1'


# --- the age of the oldest due job (D046) ---


def test_oldest_due_ages_render_as_one_gauge_per_queue_in_seconds() -> None:
    text = render(
        oldest_due_age_families(
            {"mail": timedelta(minutes=2, milliseconds=500), "sms": timedelta(0)}
        )
    )

    assert text == (
        "# HELP taskq_oldest_due_age_seconds Seconds the oldest due job of the queue has been "
        "due, as of the last count; 0 if none is due.\n"
        "# TYPE taskq_oldest_due_age_seconds gauge\n"
        'taskq_oldest_due_age_seconds{queue="mail"} 120.5\n'
        'taskq_oldest_due_age_seconds{queue="sms"} 0.0\n'
    )


def test_a_whole_number_of_seconds_and_zero_are_still_floats() -> None:
    # `0.0`, not `0`, so the sample does not change type when a job becomes due (D046).
    text = render(oldest_due_age_families({"a": timedelta(seconds=3), "b": timedelta(0)}))
    assert 'taskq_oldest_due_age_seconds{queue="a"} 3.0\n' in text
    assert 'taskq_oldest_due_age_seconds{queue="b"} 0.0\n' in text


def test_a_microsecond_survives_and_the_order_of_the_input_is_kept() -> None:
    ages = {"z": timedelta(microseconds=1), "a": timedelta(days=2)}
    text = render(oldest_due_age_families(ages))
    samples = [line for line in text.splitlines() if not line.startswith("#")]
    assert samples == [
        'taskq_oldest_due_age_seconds{queue="z"} 1e-06',
        'taskq_oldest_due_age_seconds{queue="a"} 172800.0',
    ]


def test_without_any_queue_the_age_family_is_there_without_samples() -> None:
    (family,) = oldest_due_age_families({})
    assert family.name == "taskq_oldest_due_age_seconds" and family.type == "gauge"
    assert render([family]).count("\n") == 2  # HELP and TYPE only


def test_a_queue_name_with_special_characters_is_escaped_in_the_ages() -> None:
    text = render(oldest_due_age_families({NASTY: timedelta(seconds=1)}))
    (sample,) = [line for line in text.splitlines() if line.startswith("taskq_oldest")]
    assert sample == 'taskq_oldest_due_age_seconds{queue="a\\\\b\\"c\\nd\\\\n\\\\\\"e"} 1.0'


def test_job_counts_and_ages_are_two_families_that_render_together() -> None:
    counts = {"mail": dict.fromkeys(JobStatus, 0)}
    text = render(job_families(counts) + oldest_due_age_families({"mail": timedelta(seconds=9)}))
    assert text.index("# TYPE taskq_jobs gauge") < text.index(
        "# TYPE taskq_oldest_due_age_seconds gauge"
    )
    assert text.endswith('taskq_oldest_due_age_seconds{queue="mail"} 9.0\n')
