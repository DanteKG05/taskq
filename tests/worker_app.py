"""A registry for the `taskq worker --registry worker_app:registry` tests.

The `work` task calls `hook`, which tests replace to control what a job does.
"""

from __future__ import annotations

from taskq import Job, TaskRegistry


def hook(job: Job) -> None:
    """Replaced by the test (with `monkeypatch.setattr(worker_app, "hook", ...)`)."""


registry = TaskRegistry()
not_a_registry = object()


@registry.task("work")
def work(job: Job) -> None:
    hook(job)
