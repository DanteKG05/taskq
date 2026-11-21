"""The task registry: which function runs a job, looked up by the job's task name.

A job stores only its task name (`Job.task`), so the name is what connects a
queued row to code. Names are given explicitly when registering, not taken from
the function, because they are persisted: renaming or moving a function must
not orphan the jobs already queued under its old name (DECISIONS.md D011).
"""

from __future__ import annotations

import inspect
from collections.abc import Callable

from taskq.job import Job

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
    """

    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}

    def register(self, name: str, handler: Handler) -> None:
        """Register `handler` for jobs whose task is `name`.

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

    def task[H: Handler](self, name: str) -> Callable[[H], H]:
        """Decorator form of `register`; returns the function unchanged."""

        def decorator(handler: H) -> H:
            self.register(name, handler)
            return handler

        return decorator

    def get(self, name: str) -> Handler | None:
        """Return the handler registered for `name`, or None."""
        return self._handlers.get(name)
