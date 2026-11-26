"""Command line: enqueue a job and look one up (`python -m taskq`).

    python -m taskq enqueue TASK [--queue Q] [--payload JSON] [--max-attempts N]
                                 [--idempotency-key K]
    python -m taskq get JOB_ID

Both use a `PostgresBackend` on `DATABASE_URL`, like `python -m taskq.migrate`,
and print the job as JSON on stdout (`job_to_dict`). Exit codes: 0 success;
1 the job does not exist, or the database refused or could not be reached;
2 the command line or `DATABASE_URL` is wrong.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import uuid
from collections.abc import Sequence
from typing import Any

import psycopg

from taskq.job import Job, job_to_dict
from taskq.postgres import PostgresBackend


def main(argv: Sequence[str] | None = None) -> int:
    """Run the command line with `argv` (default `sys.argv[1:]`); return the exit code."""
    args = _parser().parse_args(argv)
    try:
        return int(args.func(args))
    except _UsageError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except psycopg.errors.UndefinedTable:
        print(
            "error: the taskq tables are missing; run `python -m taskq.migrate` first",
            file=sys.stderr,
        )
        return 1
    except psycopg.Error as exc:
        # Includes a payload or text Postgres cannot store (NUL, a lone surrogate
        # escape in JSON) and a database that cannot be reached.
        print(f"error: database error: {_first_line(str(exc))}", file=sys.stderr)
        return 1
    except UnicodeEncodeError:
        # TODO(#38): remove once Job rejects these up front.
        # A lone surrogate in an argument: Python decodes undecodable command-line
        # bytes that way, and psycopg cannot send it.
        print("error: arguments must be valid Unicode text", file=sys.stderr)
        return 2


class _UsageError(Exception):
    """The command line or environment is wrong; main() prints it and exits 2."""


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m taskq", description="taskq command line")
    commands = parser.add_subparsers(dest="command", required=True)

    enqueue = commands.add_parser("enqueue", help="enqueue a job and print it as JSON")
    enqueue.add_argument("task", help="task name")
    enqueue.add_argument("--queue", default="default", help="queue name (default: %(default)s)")
    enqueue.add_argument(
        "--payload", default="{}", help="payload, a JSON object (default: %(default)s)"
    )
    enqueue.add_argument(
        "--max-attempts", type=int, default=3, help="attempts before DEAD (default: %(default)s)"
    )
    enqueue.add_argument(
        "--idempotency-key",
        help="if this queue already has a job with this key, print that job instead of adding one",
    )

    enqueue.set_defaults(func=_enqueue)

    get = commands.add_parser("get", help="print a job as JSON")
    get.add_argument("job_id", type=uuid.UUID, metavar="JOB_ID", help="the job's UUID")
    get.set_defaults(func=_get)
    return parser


def _enqueue(args: argparse.Namespace) -> int:
    payload = _parse_payload(args.payload)
    try:
        job = Job(
            task=args.task,
            payload=payload,
            queue=args.queue,
            max_attempts=args.max_attempts,
            idempotency_key=args.idempotency_key,
        )
    except ValueError as exc:
        raise _UsageError(str(exc)) from None
    stored = _backend().enqueue(job)
    if stored.id != job.id:  # the key was taken (D014)
        print(
            f"idempotency key {args.idempotency_key!r} is already used in queue "
            f"{stored.queue!r}; returning the existing job {stored.id}",
            file=sys.stderr,
        )
    _print_job(stored)
    return 0


def _get(args: argparse.Namespace) -> int:
    job = _backend().get(args.job_id)
    if job is None:
        print(f"error: no job {args.job_id}", file=sys.stderr)
        return 1
    _print_job(job)
    return 0


def _parse_payload(text: str) -> dict[str, Any]:
    try:
        # Postgres jsonb has no NaN or Infinity, which json.loads accepts by default.
        payload = json.loads(text, parse_constant=_reject_constant, parse_float=_parse_finite_float)
    except (ValueError, RecursionError) as exc:
        raise _UsageError(f"--payload is not valid JSON: {exc}") from None
    if not isinstance(payload, dict):
        raise _UsageError(f"--payload must be a JSON object, not {type(payload).__name__}")
    return payload


def _reject_constant(name: str) -> Any:
    raise ValueError(f"{name} is not allowed in JSON")


def _parse_finite_float(text: str) -> float:
    # A literal like 1e999 overflows to infinity without going through
    # parse_constant, and Postgres jsonb cannot store it either.
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"{text} is out of range for a JSON number")
    return value


def _backend() -> PostgresBackend:
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        raise _UsageError("DATABASE_URL is not set")
    return PostgresBackend(url)


def _print_job(job: Job) -> None:
    print(json.dumps(job_to_dict(job), indent=2))


def _first_line(text: str) -> str:
    lines = text.strip().splitlines()
    return lines[0] if lines else "unknown error"
