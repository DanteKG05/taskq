"""Log formatters that show a record's structured fields (DECISIONS.md D035).

taskq logs with `extra=` fields (`job_id`, `queue`, `task`, ...). A `%`-style
format string has to name each field it prints, and records differ in which
they carry, so these formatters print whatever is on the record. Nothing here
installs a handler: `python -m taskq worker` does, for its own process.

Both formatters write any value they are given without raising, and neither
lets text taken from a job begin a line that reads as another record.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, date, datetime, time
from typing import Any

# What a record has without `extra=`, plus the two `Formatter.format` adds. Anything
# else on a record is a field.
_RECORD_ATTRIBUTES = frozenset(vars(logging.makeLogRecord({}))) | {"message", "asctime"}

# The keys `JsonFormatter` writes itself; a field with one of these names is renamed.
_JSON_KEYS = frozenset({"timestamp", "level", "logger", "message", "exception", "stack"})


class TextFormatter(logging.Formatter):
    """`time LEVEL logger: message key=value ...`, for reading by eye.

    A traceback follows on indented lines, so only a record starts a line.
    """

    def format(self, record: logging.LogRecord) -> str:
        head = f"{self.formatTime(record)} {record.levelname} {record.name}: {record.getMessage()}"
        fields = "".join(
            f" {_token(name)}={_token(value)}" for name, value in _fields(record).items()
        )
        lines = [_printable(head) + fields]
        for block in (_traceback(self, record), record.stack_info or ""):
            lines += [f"    {_printable(line)}" for line in block.splitlines()]
        return "\n".join(lines)


class JsonFormatter(logging.Formatter):
    """One JSON object per record, on one line, for a log collector."""

    def format(self, record: logging.LogRecord) -> str:
        created = datetime.fromtimestamp(record.created, UTC)
        entry: dict[str, Any] = {
            "timestamp": created.isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        traceback = _traceback(self, record)
        if traceback:
            entry["exception"] = traceback
        if record.stack_info:
            entry["stack"] = record.stack_info
        for name, value in _fields(record).items():
            while name in _JSON_KEYS or name in entry:
                name = f"field_{name}"
            entry[name] = _jsonable(value)
        # ensure_ascii (the default) also escapes U+2028 and friends, which some
        # readers treat as line breaks.
        return json.dumps(entry, default=_as_text)


def _traceback(formatter: logging.Formatter, record: logging.LogRecord) -> str:
    """The record's traceback, or "" if it has none.

    A record that was formatted before it got here (one sent between processes
    by `SocketHandler`, say) has only the text, in `exc_text`.
    """
    if record.exc_info:
        return formatter.formatException(record.exc_info)
    return record.exc_text or ""


def _fields(record: logging.LogRecord) -> dict[str, Any]:
    """The record's `extra=` fields, in the order they were given."""
    return {
        str(name): value for name, value in vars(record).items() if name not in _RECORD_ATTRIBUTES
    }


def _as_text(value: object) -> str:
    """`value` as a string: ISO 8601 for dates and times, else `str()`."""
    try:
        if isinstance(value, date | time):  # a datetime is a date
            return value.isoformat()
        return str(value)
    except Exception:
        return f"<unprintable {type(value).__name__}>"


def _jsonable(value: object) -> object:
    """`value` if it can be written as strict JSON, else its text.

    NaN, a dict with a UUID for a key or a list that holds itself would
    otherwise make the whole record invalid or lose it.
    """
    try:
        json.dumps(value, default=_as_text, allow_nan=False)
    except Exception:
        return _as_text(value)
    return value


def _printable(text: str) -> str:
    """`text` on one line, with control characters (but not tabs) escaped as in JSON."""
    if text.isprintable():
        return text
    return "".join(c if c.isprintable() or c == "\t" else json.dumps(c)[1:-1] for c in text)


def _token(value: object) -> str:
    """A key or value of a text line, quoted if it would not stay one token.

    Types are not kept: the string "3" and the number 3 are both written `3`.
    """
    if value is None or isinstance(value, bool | int | float | list | tuple | dict):
        encoded = json.dumps(
            _jsonable(value), default=_as_text, ensure_ascii=False, separators=(",", ":")
        )
        return _printable(encoded)
    text = value if isinstance(value, str) else _as_text(value)
    if text and text.isprintable() and not any(c in ' "=' for c in text):
        return text
    return _printable(json.dumps(text, ensure_ascii=False))
