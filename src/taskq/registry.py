"""The task registry: which function runs a job, looked up by the job's task name.

A job stores only its task name (`Job.task`), so the name is what connects a
queued row to code. Names are given explicitly when registering, not taken from
the function, because they are persisted: renaming or moving a function must
not orphan the jobs already queued under its old name (DECISIONS.md D011).

A task can also carry its own retry `Backoff`; the worker uses it when a
handler of that task fails (DECISIONS.md D018).
"""

from __future__ import annotations

import inspect
from collections.abc import Callable

from taskq.job import Job
from taskq.retry import Backoff

#: A task handler receives the claimed job (payload, id, attempt number).
#: Its return value is ignored; raising an exception fails the attempt.
#: Handlers are synchronous: the worker does not run an event loop.
Handler = Callable[[Job], object]


class TaskRegistry:
    """Maps task names to handlers.

    Usage::

        registry = TaskRegistry()

        @registry.task("send_email")
        def send_email(job: Job) -> None:
            mailer.send(to=job.payload["to"])

        # A task that calls a slow-to-recover service can wait longer between tries.
        @registry.task("sync_crm", backoff=Backoff(base=timedelta(seconds=30)))
        def sync_crm(job: Job) -> None: ...
    """

    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}
        self._backoffs: dict[str, Backoff] = {}

    def register(self, name: str, handler: Handler, *, backoff: Backoff | None = None) -> None:
        """Register `handler` for jobs whose task is `name`.

        `backoff` is the retry policy for this task's failed attempts. None
        (the default) means "the worker's default policy", so one setting on
        the worker covers every task that does not choose its own.

        Raises ValueError if `name` is empty or already registered: two
        handlers for one name would make which one runs depend on import order.
        Raises TypeError for an `async def` handler: calling it only creates a
        coroutine, so the job would be acked without its body ever running.
        """
        if inspect.iscoroutinefunction(handler):
            raise TypeError(
                f"task {name!r}: async handlers are not supported; register a regular function"
            )
        if not name:
            raise ValueError("task name must be non-empty")
        if name in self._handlers:
            raise ValueError(f"task {name!r} is already registered")
        self._handlers[name] = handler
        if backoff is not None:
            self._backoffs[name] = backoff

    def task[H: Handler](self, name: str, *, backoff: Backoff | None = None) -> Callable[[H], H]:
        """Decorator form of `register`; returns the function unchanged."""

        def decorator(handler: H) -> H:
            self.register(name, handler, backoff=backoff)
            return handler

        return decorator

    def get(self, name: str) -> Handler | None:
        """Return the handler registered for `name`, or None."""
        return self._handlers.get(name)

    def backoff_for(self, name: str) -> Backoff | None:
        """The retry policy registered for `name`, or None to use the worker's default."""
        return self._backoffs.get(name)
