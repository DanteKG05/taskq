"""The CLI's log formatters (`taskq.logformat`, D035)."""

from __future__ import annotations

import json
import logging
import math
import subprocess
import sys
import uuid
from datetime import UTC, date, datetime
from typing import Any

import pytest

from taskq.logformat import JsonFormatter, TextFormatter

# 2026-12-12T04:17:17.651 UTC
CREATED = datetime(2026, 12, 12, 4, 17, 17, 651000, tzinfo=UTC).timestamp()


def record(msg: str = "hello", *args: object, **fields: Any) -> logging.LogRecord:
    """A record as `logger.info(msg, *args, extra=fields)` would make it."""
    made = logging.getLogger("taskq.worker").makeRecord(
        "taskq.worker", logging.INFO, __file__, 1, msg, args, None, extra=fields
    )
    made.created, made.msecs = CREATED, 651.0
    return made


def failed(message: str) -> logging.LogRecord:
    """A record carrying the traceback of a `ValueError(message)`."""
    made = record("job attempt finished: %s", "dead", task="t")
    try:
        raise ValueError(message)
    except ValueError:
        made.exc_info = sys.exc_info()
    return made


class Unprintable:
    def __str__(self) -> str:
        raise RuntimeError("no")


# --- JSON ---


def test_json_writes_the_record_and_its_fields_as_one_object() -> None:
    line = JsonFormatter().format(record("did %s", "it", queue="mail", attempt=2))

    assert "\n" not in line
    assert json.loads(line) == {
        "timestamp": "2026-12-12T04:17:17.651+00:00",
        "level": "INFO",
        "logger": "taskq.worker",
        "message": "did it",
        "queue": "mail",
        "attempt": 2,
    }


def test_json_keeps_a_traceback_and_a_stack_inside_the_line() -> None:
    made = failed("first\nsecond")
    made.stack_info = "Stack (most recent call last):\n  somewhere"

    line = JsonFormatter().format(made)

    assert len(line.splitlines()) == 1
    entry = json.loads(line)
    assert entry["exception"].startswith("Traceback")
    assert entry["exception"].endswith("ValueError: first\nsecond")
    assert entry["stack"] == made.stack_info


@pytest.mark.parametrize("breaker", ["\n", "\r", "\v", "\x85", "\u2028", "\u2029"])
def test_json_is_one_line_whatever_a_string_holds(breaker: str) -> None:
    value = f"a{breaker}b"

    line = JsonFormatter().format(record("got %s", value, task=value))

    assert line.splitlines() == [line]
    assert json.loads(line)["task"] == value
    assert json.loads(line)["message"] == f"got {value}"


def test_json_writes_what_json_cannot_hold_as_strings() -> None:
    job_id = uuid.uuid4()
    cycle: list[object] = []
    cycle.append(cycle)

    line = JsonFormatter().format(
        record(
            job_id=job_id,
            at=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
            day=date(2026, 1, 2),
            nested={"ids": [job_id]},
            nan=math.nan,
            inf=[math.inf],
            keyed={job_id: 1},
            cycle=cycle,
            broken=Unprintable(),
        )
    )

    def reject(name: str) -> None:
        raise AssertionError(f"{name} is not JSON")

    entry = json.loads(line, parse_constant=reject)
    assert entry["job_id"] == str(job_id)
    assert entry["at"] == "2026-01-02T03:04:05+00:00"
    assert entry["day"] == "2026-01-02"
    assert entry["nested"] == {"ids": [str(job_id)]}
    assert entry["nan"] == "nan"
    assert entry["inf"] == "[inf]"
    assert entry["keyed"] == str({job_id: 1})
    assert entry["cycle"] == "[[...]]"
    assert entry["broken"] == "<unprintable Unprintable>"


def test_json_renames_a_field_that_would_replace_one_of_its_own_keys() -> None:
    # `extra=` itself refuses `message`; the others are free for any caller to use.
    line = JsonFormatter().format(
        record(level="high", field_level="low", timestamp=1, logger="x", exception="y", stack="z")
    )

    entry = json.loads(line)
    assert entry["level"] == "INFO"
    assert entry["logger"] == "taskq.worker"
    assert entry["timestamp"] == "2026-12-12T04:17:17.651+00:00"
    assert "exception" not in entry and "stack" not in entry
    assert entry["field_level"] == "high"
    assert entry["field_field_level"] == "low"
    assert entry["field_timestamp"] == 1
    assert entry["field_logger"] == "x"
    assert entry["field_exception"] == "y"
    assert entry["field_stack"] == "z"


# --- text ---


def text(made: logging.LogRecord) -> str:
    """The text line, without the timestamp (which is in local time)."""
    formatter = TextFormatter()
    output = formatter.format(made)
    stamp = f"{formatter.formatTime(made)} "
    assert output.startswith(stamp)
    return output.removeprefix(stamp)


def test_text_puts_the_fields_after_the_message() -> None:
    job_id = uuid.uuid4()

    line = text(record("did %s", "it", job_id=job_id, attempt=2, duration_ms=1.5))

    assert line == f"INFO taskq.worker: did it job_id={job_id} attempt=2 duration_ms=1.5"


def test_text_without_fields_is_the_plain_message() -> None:
    assert text(record("hello")) == "INFO taskq.worker: hello"


@pytest.mark.parametrize(
    ("value", "written"),
    [
        ("mail", "mail"),
        ("café", "café"),
        ("", '""'),
        ("two words", '"two words"'),
        ("a=b", '"a=b"'),
        ('say "hi"', r'"say \"hi\""'),
        ("a\nb", r'"a\nb"'),
        ("a\rb", r'"a\rb"'),
        ("a\tb", r'"a\tb"'),
        ("a\x1b[2Jb", r'"a\u001b[2Jb"'),
        ("a\x85b\u2028c\x7f", r'"a\u0085b\u2028c\u007f"'),
        ("\udcff", r'"\udcff"'),
        (None, "null"),
        (True, "true"),
        (3, "3"),
        (math.nan, '"nan"'),
        (["a", "b c"], '["a","b c"]'),
        (["x\u2028"], r'["x\u2028"]'),
        (datetime(2026, 1, 2, 3, 4, tzinfo=UTC), "2026-01-02T03:04:00+00:00"),
        (Unprintable(), '"<unprintable Unprintable>"'),
    ],
)
def test_text_quotes_a_value_only_when_it_could_be_misread(value: object, written: str) -> None:
    assert text(record(value=value)) == f"INFO taskq.worker: hello value={written}"


def test_text_escapes_a_field_name_that_could_be_misread() -> None:
    line = text(record(**{"a b\nc": 1}))

    assert line == r'INFO taskq.worker: hello "a b\nc"=1'


def test_text_keeps_a_multi_line_message_on_one_line() -> None:
    line = text(record("got %s", "x\n2026-12-12 04:17:17,651 ERROR forged"))

    assert line == r"INFO taskq.worker: got x\n2026-12-12 04:17:17,651 ERROR forged"


def test_text_indents_every_line_of_a_traceback_and_a_stack() -> None:
    made = failed("boom\n2026-12-12 ERROR forged\rover\x1b[1A\u2028again")
    made.stack_info = "Stack (most recent call last):\nsomewhere"

    output = text(made)

    first, *rest = output.split("\n")
    assert first == "INFO taskq.worker: job attempt finished: dead task=t"
    assert all(line.startswith("    ") for line in rest), rest
    assert rest[0] == "    Traceback (most recent call last):"
    assert "    2026-12-12 ERROR forged" in rest
    assert r"    over\u001b[1A" in rest
    assert "    again" in rest
    assert rest[-1] == "    somewhere"
    assert output.splitlines() == output.split("\n")  # nothing else breaks a line
    assert "\x1b" not in output


@pytest.mark.parametrize("formatter", [TextFormatter(), JsonFormatter()], ids=["text", "json"])
def test_a_traceback_that_arrives_already_formatted_is_kept(formatter: logging.Formatter) -> None:
    made = record("failed")
    made.exc_text = "Traceback (most recent call last):\nValueError: boom"

    output = formatter.format(made)

    assert "ValueError: boom" in output
    if isinstance(formatter, JsonFormatter):
        assert json.loads(output)["exception"] == made.exc_text
    else:
        assert output.split("\n")[1:] == [f"    {line}" for line in made.exc_text.split("\n")]


# --- the library ---


def test_importing_taskq_configures_no_logging() -> None:
    code = (
        "import logging, taskq, taskq.cli, taskq.logformat\n"
        "names = ['root', *logging.root.manager.loggerDict]\n"
        "loggers = [logging.getLogger(name) for name in names]\n"
        "assert [lg.name for lg in loggers if lg.name.startswith(('root', 'taskq'))"
        " and lg.handlers] == []\n"
    )

    subprocess.run([sys.executable, "-c", code], check=True, timeout=60)
