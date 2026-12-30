"""Command line: enqueue, inspect, count and re-drive jobs, and run workers (`python -m taskq`).

    python -m taskq enqueue TASK [--queue Q] [--payload JSON] [--max-attempts N]
                                 [--priority N] [--idempotency-key K]
    python -m taskq get JOB_ID
    python -m taskq dead [--queue Q] [--limit N]
    python -m taskq redrive JOB_ID
    python -m taskq redrive-dead [--queue Q] [--limit N]
    python -m taskq stats [--queue Q | --by-queue]
    python -m taskq rate-limit set QUEUE --rate R --burst B
    python -m taskq rate-limit show QUEUE
    python -m taskq rate-limit clear QUEUE
    python -m taskq worker --registry MODULE:ATTR [--queue Q] [--workers N]
                           [--visibility-timeout S] [--max-run-time S] [--reap-interval S]
                           [--shutdown-timeout S] [--log-format text|json]
                           [--metrics-port PORT [--metrics-host HOST]]

All use a `PostgresBackend` on `DATABASE_URL`, like `python -m taskq.migrate`.
`enqueue`, `get` and `redrive` print the job as JSON on stdout (`job_to_dict`);
`dead` prints a JSON array of them, newest first. `redrive-dead` re-drives up to
`--limit` of them in one step and prints `{"redriven": N}` (D042). `stats` prints one object of
job counts by status, for one queue or summed over all of them (D030), or with
`--by-queue` one such object for each queue that has jobs (D040); each also has
`oldest_due_age_seconds`, how long the oldest due job has waited (D046).
`rate-limit` prints `{"queue", "rate", "burst"}` (D027): `set` and `show` the
limit the queue now has, `clear` the same with `rate` and `burst` null. `worker`
runs a `WorkerPool` until SIGINT or SIGTERM, then lets running jobs finish. It
logs to stderr with each record's fields, as text or one JSON object per line
(D035), and with `--metrics-port` serves its attempt totals at `GET /metrics` for
Prometheus (D045).
Exit codes: 0 success (for `worker`: shut down with every job finished); 1 the
job does not exist (or, for `redrive`, is not dead; for `rate-limit show`, the
queue has no limit), the database refused or could not be reached, or `worker`
gave up on jobs still running at its shutdown timeout or could not listen on its
metrics port; 2 the command line or `DATABASE_URL` is wrong.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib
import json
import logging
import math
import os
import re
import signal
import sys
import threading
import types
import uuid
from collections.abc import Iterator, Sequence
from datetime import timedelta
from typing import Any

import psycopg

from taskq.backend import DEFAULT_VISIBILITY_TIMEOUT, NotDeadError, oldest_due_ages
from taskq.job import (
    MAX_PRIORITY,
    MIN_PRIORITY,
    Job,
    JobStatus,
    job_to_dict,
    require_storable_queue,
)
from taskq.logformat import JsonFormatter, TextFormatter
from taskq.metrics import AttemptMetrics
from taskq.metrics_server import DEFAULT_HOST, MetricsServer
from taskq.pool import DEFAULT_SHUTDOWN_TIMEOUT, DEFAULT_WORKERS, WorkerPool
from taskq.postgres import PostgresBackend
from taskq.ratelimit import RateLimit, rate_limit_to_dict
from taskq.registry import TaskRegistry

# The default of `Backend.list_dead(limit=)`, repeated here so that `--help` can show it.
DEAD_LIMIT_DEFAULT = 100
# Postgres takes a LIMIT as a bigint; `list_dead` is only implemented on Postgres here.
_MAX_LIMIT = 2**63 - 1
# The key `stats` adds after the status counts: seconds as a float, 0.0 if none is due (D046).
_OLDEST_DUE_AGE_KEY = "oldest_due_age_seconds"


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
        # A lone surrogate in DATABASE_URL: Python decodes undecodable environment bytes
        # that way, and psycopg cannot encode it when it connects. A queue name or a task
        # is refused earlier, by `Job` or `_check_queue` (D038, D044).
        print("error: DATABASE_URL must be valid Unicode text", file=sys.stderr)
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
        "--priority",
        type=_priority,
        default=0,
        help="higher runs first within a queue (default: %(default)s; a 32-bit integer, "
        "negative allowed)",
    )
    enqueue.add_argument(
        "--idempotency-key",
        help="if this queue already has a job with this key, print that job instead of adding one",
    )

    enqueue.set_defaults(func=_enqueue)

    get = commands.add_parser("get", help="print a job as JSON")
    get.add_argument("job_id", type=uuid.UUID, metavar="JOB_ID", help="the job's UUID")
    get.set_defaults(func=_get)

    dead = commands.add_parser(
        "dead", help="list dead jobs (those that ran out of attempts) as a JSON array, newest first"
    )
    dead.add_argument("--queue", help="only this queue (default: every queue)")
    dead.add_argument(
        "--limit",
        type=_positive_int,
        default=DEAD_LIMIT_DEFAULT,
        help="at most this many jobs (default: %(default)s)",
    )
    dead.set_defaults(func=_dead)

    redrive = commands.add_parser(
        "redrive", help="send a dead job back to the queue with fresh attempts; print it as JSON"
    )
    redrive.add_argument("job_id", type=uuid.UUID, metavar="JOB_ID", help="the job's UUID")
    redrive.set_defaults(func=_redrive)

    redrive_dead = commands.add_parser(
        "redrive-dead",
        help="send up to --limit dead jobs, newest first, back to the queue in one step; "
        'print {"redriven": N}',
    )
    redrive_dead.add_argument("--queue", help="only this queue (default: every queue)")
    redrive_dead.add_argument(
        "--limit",
        type=_positive_int,
        default=DEAD_LIMIT_DEFAULT,
        help="at most this many jobs (default: %(default)s)",
    )
    redrive_dead.set_defaults(func=_redrive_dead)

    stats = commands.add_parser(
        "stats", help="print job counts by status, and how long the oldest due job has waited"
    )
    stats_scope = stats.add_mutually_exclusive_group()
    stats_scope.add_argument(
        "--queue", help="only this queue (default: the total over every queue)"
    )
    stats_scope.add_argument(
        "--by-queue",
        action="store_true",
        help="one object of counts for each queue that has jobs, keyed by queue name",
    )
    stats.set_defaults(func=_stats)

    rate_limit = commands.add_parser(
        "rate-limit", help="set, show or clear how fast a queue's jobs are handed to workers"
    )
    rate_limit_commands = rate_limit.add_subparsers(dest="rate_limit_command", required=True)

    limit_set = rate_limit_commands.add_parser(
        "set", help="cap QUEUE at --rate jobs a second, --burst at once; print the limit as JSON"
    )
    limit_set.add_argument("queue", metavar="QUEUE", help="queue name")
    limit_set.add_argument(
        "--rate",
        required=True,
        type=_positive_rate,
        help="jobs per second the bucket refills with, e.g. 10 or 0.5",
    )
    limit_set.add_argument(
        "--burst",
        required=True,
        type=_positive_int,
        help="the bucket's size: the most jobs that can go out at once (1 to 2147483647)",
    )
    limit_set.set_defaults(func=_rate_limit_set)

    limit_show = rate_limit_commands.add_parser(
        "show", help="print QUEUE's rate limit as JSON; exit 1 if it has none"
    )
    limit_show.add_argument("queue", metavar="QUEUE", help="queue name")
    limit_show.set_defaults(func=_rate_limit_show)

    limit_clear = rate_limit_commands.add_parser(
        "clear", help="lift QUEUE's rate limit (nothing to do if it has none)"
    )
    limit_clear.add_argument("queue", metavar="QUEUE", help="queue name")
    limit_clear.set_defaults(func=_rate_limit_clear)

    worker = commands.add_parser(
        "worker", help="run a pool of workers until SIGINT or SIGTERM, then finish running jobs"
    )
    worker.add_argument(
        "--registry",
        required=True,
        metavar="MODULE:ATTR",
        help="the TaskRegistry holding the handlers, e.g. myapp.tasks:registry "
        "(imported from the current directory or the Python path)",
    )
    worker.add_argument("--queue", default="default", help="queue name (default: %(default)s)")
    worker.add_argument(
        "--workers",
        type=int,
        default=DEFAULT_WORKERS,
        help="concurrent workers (default: %(default)s)",
    )
    worker.add_argument(
        "--visibility-timeout",
        type=_positive_seconds,
        default=DEFAULT_VISIBILITY_TIMEOUT.total_seconds(),
        metavar="SECONDS",
        help="how long a claim lasts before the job may be reaped; a running worker extends "
        "it every third of this while a handler runs, so it only has to cover a worker that "
        "died; each running job then costs a database write per extension, so do not set "
        "it to a few seconds on many workers (default: %(default)s)",
    )
    worker.add_argument(
        "--max-run-time",
        type=_positive_seconds,
        metavar="SECONDS",
        help="stop extending a job's claim once its handler has run this long, so a handler "
        "that hangs forever loses its job to the reaper, which retries it; at least the "
        "visibility timeout; the handler itself is not interrupted (default: no limit)",
    )
    worker.add_argument(
        "--reap-interval",
        type=_positive_seconds,
        metavar="SECONDS",
        help="time between reaps of expired claims (default: a tenth of the visibility timeout)",
    )
    worker.add_argument(
        "--shutdown-timeout",
        type=_non_negative_seconds,
        default=DEFAULT_SHUTDOWN_TIMEOUT,
        metavar="SECONDS",
        help="after a signal, how long to wait for running jobs (default: %(default)s)",
    )
    worker.add_argument(
        "--log-format",
        choices=("text", "json"),
        help="how log records and their fields are written to stderr: text, or one JSON "
        "object per line (default: text)",
    )
    worker.add_argument(
        "--metrics-port",
        type=_port,
        metavar="PORT",
        help="serve this process's attempt totals at http://HOST:PORT/metrics for Prometheus "
        "(default: off; 0 picks a free port and logs it)",
    )
    worker.add_argument(
        "--metrics-host",
        metavar="HOST",
        help="the address the metrics endpoint listens on; it has no authentication "
        f"(default: {DEFAULT_HOST}; needs --metrics-port)",
    )
    worker.set_defaults(func=_worker)
    return parser


def _enqueue(args: argparse.Namespace) -> int:
    payload = _parse_payload(args.payload)
    try:
        job = Job(
            task=args.task,
            payload=payload,
            queue=args.queue,
            max_attempts=args.max_attempts,
            priority=args.priority,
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


def _check_queue(queue: str | None) -> None:
    """Exit 2 with the backend's message if `queue` has a NUL or a lone surrogate.

    Python decodes undecodable command-line bytes as lone surrogates, so this is
    reachable from a shell. The backends refuse the same names (D044); checking here
    keeps the error a usage error, printed before the database is looked at.
    """
    try:
        require_storable_queue(queue)
    except ValueError as exc:
        raise _UsageError(str(exc)) from None


def _dead(args: argparse.Namespace) -> int:
    _check_queue(args.queue)
    jobs = _backend().list_dead(args.queue, limit=args.limit)
    _print_json([job_to_dict(job) for job in jobs])
    return 0


def _redrive(args: argparse.Namespace) -> int:
    try:
        job = _backend().redrive(args.job_id)
    except KeyError:
        print(f"error: no job {args.job_id}", file=sys.stderr)
        return 1
    except NotDeadError as exc:
        # Someone else may have re-driven it, or it never died: the message has the status.
        print(f"error: {exc}", file=sys.stderr)
        return 1
    _print_job(job)
    return 0


def _redrive_dead(args: argparse.Namespace) -> int:
    # Fewer than `--limit` (even 0) does not prove that no dead job is left: Postgres
    # skips rows another call holds (D039).
    _check_queue(args.queue)
    count = _backend().redrive_dead(args.queue, limit=args.limit)
    _print_json({"redriven": count})
    return 0


def _stats(args: argparse.Namespace) -> int:
    _check_queue(args.queue)
    backend = _backend()
    per_queue = backend.stats(args.queue)
    # One cheap probe for each queue that has jobs, named by the counts just read (D034, D046).
    # A queue with none due, or with no jobs at all, has age 0.
    # (`per_queue` is iterated for its keys, the queues that have jobs.)
    ages = oldest_due_ages(backend, per_queue)
    if args.by_queue:
        # The parser refuses `--queue` together with `--by-queue`, so this is every queue.
        # The backend lists them in name order and leaves out a queue with no jobs (D029), so
        # an empty table is `{}`; dicts keep that order when printed (D040).
        _print_json(
            {
                queue: {status.value: counts[status] for status in JobStatus}
                | {_OLDEST_DUE_AGE_KEY: ages[queue].total_seconds()}
                for queue, counts in per_queue.items()
            }
        )
        return 0
    # The sum also gives the zeros for an unknown queue or an empty table. The oldest due job
    # of all the queues is the oldest of their oldest.
    totals = per_queue.values()
    _print_json(
        {status.value: sum(counts[status] for counts in totals) for status in JobStatus}
        | {_OLDEST_DUE_AGE_KEY: max(ages.values(), default=timedelta(0)).total_seconds()}
    )
    return 0


def _rate_limit_set(args: argparse.Namespace) -> int:
    _check_queue(args.queue)
    try:
        limit = RateLimit(rate=args.rate, burst=args.burst)
    except ValueError as exc:  # e.g. a burst above what the column holds, or 1e999 for the rate
        raise _UsageError(str(exc)) from None
    # The backend keeps the bucket's tokens when the same limit is set again (D026).
    _backend().set_rate_limit(args.queue, limit)
    _print_json(rate_limit_to_dict(args.queue, limit))
    return 0


def _rate_limit_show(args: argparse.Namespace) -> int:
    _check_queue(args.queue)
    limit = _backend().get_rate_limit(args.queue)
    if limit is None:
        print(f"error: queue {args.queue!r} has no rate limit", file=sys.stderr)
        return 1
    _print_json(rate_limit_to_dict(args.queue, limit))
    return 0


def _rate_limit_clear(args: argparse.Namespace) -> int:
    _check_queue(args.queue)
    _backend().set_rate_limit(args.queue, None)
    _print_json(rate_limit_to_dict(args.queue, None))
    return 0


def _worker(args: argparse.Namespace) -> int:
    _check_queue(args.queue)  # before `--registry` is imported or the database is looked at
    if args.metrics_host is not None:
        if args.metrics_port is None:
            raise _UsageError("--metrics-host needs --metrics-port")
        _check_metrics_host(args.metrics_host)
    registry = _load_registry(args.registry)
    metrics = AttemptMetrics() if args.metrics_port is not None else None
    try:
        pool = WorkerPool(
            _backend(),
            registry,
            queue=args.queue,
            workers=args.workers,
            visibility_timeout=timedelta(seconds=args.visibility_timeout),
            max_run_time=(
                None if args.max_run_time is None else timedelta(seconds=args.max_run_time)
            ),
            reap_interval=args.reap_interval,
            shutdown_timeout=args.shutdown_timeout,
            observer=metrics,
        )
    except (ValueError, OverflowError) as exc:
        # OverflowError: timedelta cannot hold an absurdly large --visibility-timeout
        # or --max-run-time.
        raise _UsageError(str(exc) or "a setting is out of range") from None
    _configure_logging(args.log_format)
    with contextlib.ExitStack() as stack:
        if metrics is not None:
            # Bound before the pool starts, so an address that is taken stops the command
            # before any job has been claimed (D045).
            host = DEFAULT_HOST if args.metrics_host is None else args.metrics_host
            try:
                server = MetricsServer(metrics, host=host, port=args.metrics_port)
            except (
                OSError,
                UnicodeError,
            ) as exc:  # UnicodeError: a host name part over 63 characters
                print(
                    f"error: cannot listen on {host}:{args.metrics_port} for metrics: "
                    f"{_first_line(str(exc))}",
                    file=sys.stderr,
                )
                return 1
            stack.enter_context(server)  # serves until the pool has stopped
        stack.enter_context(_stop_on_signals(pool))
        drained = pool.run()
    if not drained:
        print(
            "error: shutdown timeout reached with jobs still running; "
            "they stay RUNNING until their claims expire and are reaped",
            file=sys.stderr,
        )
        return 1
    return 0


def _check_metrics_host(host: str) -> None:
    """Refuse a `--metrics-host` that would not mean what it says (D045)."""
    if not host:
        # An empty host binds every interface, the opposite of the loopback default, and
        # `--metrics-host "$UNSET"` is an easy way to write one.
        raise _UsageError(
            "--metrics-host must not be empty; use 0.0.0.0 to listen on every interface"
        )
    try:
        host.encode()
    except UnicodeEncodeError:  # undecodable command-line bytes arrive as lone surrogates
        raise _UsageError("--metrics-host must be valid Unicode text") from None


def _configure_logging(log_format: str | None) -> None:
    """Send INFO and above to stderr with each record's fields (D035).

    A root logger that already has a handler (the `--registry` module set up
    logging when it was imported) is left alone; `--log-format`, if it was
    given, is then reported as ignored.
    """
    if logging.getLogger().handlers:
        if log_format is not None:
            print(
                "warning: --log-format is ignored: logging was already configured, "
                "for example by the --registry module",
                file=sys.stderr,
            )
        return
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter() if log_format == "json" else TextFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])


@contextlib.contextmanager
def _stop_on_signals(pool: WorkerPool) -> Iterator[None]:
    """Stop `pool` on the first SIGINT or SIGTERM; a second one gets the previous behavior.

    The previous handlers (by default: Ctrl-C raises KeyboardInterrupt, SIGTERM
    kills the process) are restored as soon as the first signal arrives, so an
    operator can still abort a shutdown that is waiting on a stuck job. Must be
    called from the main thread, the only one that can install signal handlers.
    """
    signals = (signal.SIGINT, signal.SIGTERM)
    previous = {sig: signal.getsignal(sig) for sig in signals}

    def restore() -> None:
        for sig, handler in previous.items():
            signal.signal(sig, handler)

    def on_signal(signum: int, frame: types.FrameType | None) -> None:
        restore()
        # Not `pool.stop()` itself: this handler interrupts the main thread, which may be
        # inside Event.wait holding the lock that `Event.set` needs. A separate thread
        # takes that lock the ordinary way, once the main thread has released it.
        threading.Thread(target=pool.stop, name="taskq-signal-stop", daemon=True).start()

    for sig in signals:
        signal.signal(sig, on_signal)
    try:
        yield
    finally:
        restore()


def _non_negative_seconds(text: str) -> float:
    """argparse `type=` for a finite number of seconds >= 0 (rejects NaN and infinity)."""
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a number of seconds") from None
    if not (0 <= value < math.inf):
        raise argparse.ArgumentTypeError(f"{text!r} must be a finite number of seconds >= 0")
    return value


def _positive_int(text: str) -> int:
    """argparse `type=` for an integer >= 1 that Postgres accepts as a LIMIT."""
    # int() alone would also take "1_000", " 5 " and non-ASCII digits.
    if not re.fullmatch(r"-?[0-9]+", text):
        raise argparse.ArgumentTypeError(f"{text!r} is not an integer")
    try:
        value = int(text)
    except ValueError:  # more digits than int() converts
        raise argparse.ArgumentTypeError(f"{text!r} is not an integer") from None
    if not 1 <= value <= _MAX_LIMIT:
        raise argparse.ArgumentTypeError(f"{text!r} must be between 1 and {_MAX_LIMIT}")
    return value


def _port(text: str) -> int:
    """argparse `type=` for a TCP port, 0 meaning "any free port"."""
    try:
        value = int(text)
    except ValueError:  # not an integer, or more digits than int() converts
        raise argparse.ArgumentTypeError(f"{text!r} is not an integer") from None
    if not 0 <= value <= 65535:
        raise argparse.ArgumentTypeError(f"{text!r} must be between 0 and 65535")
    return value


def _priority(text: str) -> int:
    """argparse `type=` for a `Job.priority`: an integer in `Job`'s range, negative allowed."""
    # Like _positive_int: int() alone would also take "1_000", " 5 " and non-ASCII digits.
    if not re.fullmatch(r"-?[0-9]+", text):
        raise argparse.ArgumentTypeError(f"{text!r} is not an integer")
    try:
        value = int(text)
    except ValueError:  # more digits than int() converts
        raise argparse.ArgumentTypeError(f"{text!r} is not an integer") from None
    if not MIN_PRIORITY <= value <= MAX_PRIORITY:
        raise argparse.ArgumentTypeError(
            f"{text!r} must be between {MIN_PRIORITY} and {MAX_PRIORITY}"
        )
    return value


def _positive_rate(text: str) -> float:
    """argparse `type=` for a rate in jobs per second: a plain decimal number above 0."""
    # float() alone would also take "1_0", " 5 ", "nan", "inf" and non-ASCII digits.
    if not re.fullmatch(r"(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", text):
        raise argparse.ArgumentTypeError(f"{text!r} is not a number")
    value = float(text)
    if not 0 < value < math.inf:  # 0, 0.0e5, or 1e999 (which float() turns into infinity)
        raise argparse.ArgumentTypeError(f"{text!r} must be greater than 0 and finite")
    return value


def _positive_seconds(text: str) -> float:
    """argparse `type=` for a finite number of seconds > 0."""
    value = _non_negative_seconds(text)
    if value == 0:
        raise argparse.ArgumentTypeError(f"{text!r} must be greater than 0")
    return value


def _load_registry(spec: str) -> TaskRegistry:
    """Resolve `MODULE:ATTR` (ATTR may be dotted) to a `TaskRegistry`."""
    module_name, sep, attr = spec.partition(":")
    if not (module_name and sep and attr):
        raise _UsageError(f"--registry must look like MODULE:ATTR, not {spec!r}")
    try:
        value: Any = importlib.import_module(module_name)
        for part in attr.split("."):
            value = getattr(value, part)
    except ImportError as exc:
        raise _UsageError(f"cannot import {module_name!r} for --registry: {exc}") from None
    except AttributeError:
        raise _UsageError(f"{module_name!r} has no attribute {attr!r}") from None
    if not isinstance(value, TaskRegistry):
        raise _UsageError(f"{spec} is a {type(value).__name__}, not a TaskRegistry")
    return value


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
    _print_json(job_to_dict(job))


def _print_json(value: object) -> None:
    print(json.dumps(value, indent=2))


def _first_line(text: str) -> str:
    lines = text.strip().splitlines()
    return lines[0] if lines else "unknown error"
