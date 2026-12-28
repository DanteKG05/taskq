"""Prometheus text exposition format, version 0.0.4 (D036).

A pure module: metric families go in, text comes out, and nothing here opens a
socket, reads a clock or touches a file. The admin API's `GET /metrics` (#95)
and the worker's metrics port (#96) both serve what `render` returns, so the
escaping rules that the format is strict about are written and tested once.

    text = render(attempt_families(metrics.snapshot()))
"""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from types import MappingProxyType
from typing import Literal

from taskq.job import JobStatus
from taskq.metrics import AttemptTotals

#: The `Content-Type` of a scrape response: the text format, version 0.0.4, as UTF-8.
CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

MetricType = Literal["counter", "gauge", "summary", "untyped"]

_METRIC_TYPES: frozenset[str] = frozenset({"counter", "gauge", "summary", "untyped"})
_METRIC_NAME = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")
_LABEL_NAME = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")

# `str.translate` replaces each character once, so the backslash that an escape
# adds is never escaped again (a chain of `.replace` calls gets that wrong
# unless the backslash comes first).
_ESCAPE_LABEL_VALUE = str.maketrans({"\\": "\\\\", '"': '\\"', "\n": "\\n"})
_ESCAPE_HELP = str.maketrans({"\\": "\\\\", "\n": "\\n"})

#: Suffixes a sample of a `summary` family can have: the name of the family
#: followed by one of these. Quantiles are not supported.
_SUMMARY_SUFFIXES = ("_sum", "_count")


@dataclass(frozen=True)
class Sample:
    """One line of a family: a value for one set of labels.

    `suffix` is appended to the family's name and is `""` except in a summary,
    whose samples are `<name>_sum` and `<name>_count`. Labels are written in the
    order given, so the output is as deterministic as the caller's order.
    """

    labels: Mapping[str, str]
    value: float
    suffix: str = ""

    def __post_init__(self) -> None:
        for name, label_value in self.labels.items():
            if _LABEL_NAME.fullmatch(name) is None or name.startswith("__"):
                raise ValueError(f"invalid label name {name!r}")
            if not isinstance(label_value, str):
                raise TypeError(f"the value of label {name!r} must be a str")
        # bool is an int, but `True` is not a number the format can read.
        if isinstance(self.value, bool) or not isinstance(self.value, int | float):
            raise TypeError("a sample value must be an int or a float")
        # A read-only copy: a caller that keeps and changes its dict cannot change a
        # sample, and the sample's labels cannot be changed through the sample either.
        object.__setattr__(self, "labels", MappingProxyType(dict(self.labels)))


@dataclass(frozen=True)
class MetricFamily:
    """A metric: its name, type and help text, and the samples that go with them.

    A family without samples is still rendered, as its `# HELP` and `# TYPE`
    lines, so a scraper learns that the metric exists before it has a value.
    """

    name: str
    type: MetricType
    help: str
    samples: Sequence[Sample] = field(default=())

    def __post_init__(self) -> None:
        if _METRIC_NAME.fullmatch(self.name) is None:
            raise ValueError(f"invalid metric name {self.name!r}")
        if self.type not in _METRIC_TYPES:
            raise ValueError(f"invalid metric type {self.type!r}")
        if not self.help:
            raise ValueError(f"metric {self.name!r} needs help text")
        object.__setattr__(self, "samples", tuple(self.samples))
        allowed = _SUMMARY_SUFFIXES if self.type == "summary" else ("",)
        for sample in self.samples:
            if sample.suffix not in allowed:
                raise ValueError(
                    f"a sample of {self.type} metric {self.name!r} cannot have suffix "
                    f"{sample.suffix!r}"
                )


def _escape_label_value(value: str) -> str:
    """Escape a label value as the format requires: backslash, double quote and line feed."""
    return value.translate(_ESCAPE_LABEL_VALUE)


def _escape_help(text: str) -> str:
    """Escape `# HELP` text as the format requires: backslash and line feed (not quotes)."""
    return text.translate(_ESCAPE_HELP)


def _format_value(value: float) -> str:
    """A sample value as the format writes it: integers as digits, floats with `repr`
    (which round-trips), and `NaN`, `+Inf` and `-Inf` spelled the way the format does.
    """
    if isinstance(value, int):
        return str(value)
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "+Inf" if value > 0 else "-Inf"
    return repr(value)


def render(families: Iterable[MetricFamily]) -> str:
    """The text exposition of `families`, in the order given.

    Each family is its `# HELP` and `# TYPE` lines followed by one line per
    sample; every line, the last included, ends with a line feed. No families
    gives the empty string, which is a valid (empty) scrape. The caller encodes
    the text as UTF-8 and sends it with the content type
    `text/plain; version=0.0.4; charset=utf-8`.

    Raises ValueError for output a scraper would reject: two families with one
    name, a name that a summary's `_sum` or `_count` samples would also use, or
    two samples of one family with the same name and labels. Only these are
    checked; the values themselves are the caller's.
    """
    lines: list[str] = []
    names: set[str] = set()
    for family in families:
        emitted = {family.name}
        if family.type == "summary":
            emitted |= {family.name + suffix for suffix in _SUMMARY_SUFFIXES}
        clash = names & emitted
        if clash:
            raise ValueError(f"metric {sorted(clash)[0]!r} appears more than once")
        names |= emitted
        lines.append(f"# HELP {family.name} {_escape_help(family.help)}")
        lines.append(f"# TYPE {family.name} {family.type}")
        series: set[tuple[str, tuple[tuple[str, str], ...]]] = set()
        for sample in family.samples:
            key = (sample.suffix, tuple(sample.labels.items()))
            if key in series:
                raise ValueError(
                    f"metric {family.name + sample.suffix!r} has two samples with the "
                    f"labels {dict(sample.labels)!r}"
                )
            series.add(key)
            lines.append(_sample_line(family.name, sample))
    return "".join(f"{line}\n" for line in lines)


def _sample_line(family_name: str, sample: Sample) -> str:
    name = family_name + sample.suffix
    if sample.labels:
        pairs = ",".join(f'{k}="{_escape_label_value(v)}"' for k, v in sample.labels.items())
        name = f"{name}{{{pairs}}}"
    return f"{name} {_format_value(sample.value)}"


def attempt_families(totals: Iterable[AttemptTotals]) -> list[MetricFamily]:
    """The families for `AttemptMetrics.snapshot()` (D033), in the order of `totals`.

    - `taskq_attempts_total{queue,task,outcome}`, a counter of finished attempts.
    - `taskq_attempt_duration_seconds`, a summary with `_sum` and `_count` per the
      same labels: the handlers' run time in seconds (the snapshot has
      milliseconds, D033) and the number of attempts it adds up.

    Both families are always present, with no samples before any attempt has
    finished. The metric and label names are an interface (D036).
    """
    attempt_samples: list[Sample] = []
    duration_samples: list[Sample] = []
    for entry in totals:
        labels = {"queue": entry.queue, "task": entry.task, "outcome": entry.outcome}
        attempt_samples.append(Sample(labels, entry.attempts))
        duration_samples.append(Sample(labels, entry.duration_ms / 1000, "_sum"))
        duration_samples.append(Sample(labels, entry.attempts, "_count"))
    return [
        MetricFamily(
            "taskq_attempts_total",
            "counter",
            "Finished job attempts, by queue, task and outcome.",
            attempt_samples,
        ),
        MetricFamily(
            "taskq_attempt_duration_seconds",
            "summary",
            "Time the handlers of finished attempts ran, in seconds, by queue, task and outcome.",
            duration_samples,
        ),
    ]


def job_families(stats: Mapping[str, Mapping[JobStatus, int]]) -> list[MetricFamily]:
    """The family for `Backend.stats()` (D029), in the order of `stats`.

    `taskq_jobs{queue,status}` is a gauge: the number of jobs a queue has in a
    status, `status` being a `JobStatus` value (`queued`, `running`, `succeeded`
    or `dead`). A queue with no jobs is not in `stats`, so it has no series; the
    family itself is always present. The metric and label names are an interface
    (D041).
    """
    samples = [
        Sample({"queue": queue, "status": status.value}, count)
        for queue, counts in stats.items()
        for status, count in counts.items()
    ]
    return [
        MetricFamily(
            "taskq_jobs",
            "gauge",
            "Jobs by queue and status, as of the last count.",
            samples,
        )
    ]


def oldest_due_age_families(ages: Mapping[str, timedelta]) -> list[MetricFamily]:
    """The family for `taskq.backend.oldest_due_ages` (D034, D046), in the order of `ages`.

    `taskq_oldest_due_age_seconds{queue}` is a gauge: how long the oldest due
    job of the queue has been due, in seconds, and 0 for a queue that has jobs
    but none due. It is always a float, so a series reads `0.0`, not `0`. A
    queue that is not in `ages` has no series; the family itself is always
    present. The metric and label names are an interface (D046).
    """
    samples = [Sample({"queue": queue}, age.total_seconds()) for queue, age in ages.items()]
    return [
        MetricFamily(
            "taskq_oldest_due_age_seconds",
            "gauge",
            "Seconds the oldest due job of the queue has been due, as of the last count; "
            "0 if none is due.",
            samples,
        )
    ]
