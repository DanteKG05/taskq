from __future__ import annotations

from datetime import timedelta

import pytest

from taskq import Backoff, Job, TaskRegistry


def test_task_decorator_registers_the_function_and_returns_it_unchanged() -> None:
    registry = TaskRegistry()

    def send_email(job: Job) -> None:
        pass

    assert registry.task("send_email")(send_email) is send_email
    assert registry.get("send_email") is send_email


def test_register_under_an_explicit_name() -> None:
    registry = TaskRegistry()

    def handler(job: Job) -> None:
        pass

    registry.register("emails.send", handler)
    assert registry.get("emails.send") is handler
    # The function's own name is not registered: the stored name is the contract.
    assert registry.get("handler") is None


def test_get_unknown_task_returns_none() -> None:
    assert TaskRegistry().get("nope") is None


def test_registering_a_name_twice_raises() -> None:
    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    with pytest.raises(ValueError, match="already registered"):
        registry.register("t", lambda job: None)


def test_empty_task_name_is_rejected() -> None:
    with pytest.raises(ValueError, match="non-empty"):
        TaskRegistry().register("", lambda job: None)


def test_async_handlers_are_rejected() -> None:
    registry = TaskRegistry()

    async def send_email(job: Job) -> None:
        pass

    with pytest.raises(TypeError, match="async handlers are not supported"):
        registry.task("send_email")(send_email)
    assert registry.get("send_email") is None


def test_a_task_can_register_its_own_backoff() -> None:
    registry = TaskRegistry()
    policy = Backoff(base=timedelta(seconds=30))

    @registry.task("sync", backoff=policy)
    def sync(job: Job) -> None:
        pass

    registry.register("emails.send", lambda job: None, backoff=policy)
    assert registry.backoff_for("sync") is policy
    assert registry.backoff_for("emails.send") is policy


def test_backoff_for_is_none_unless_the_task_registered_one() -> None:
    registry = TaskRegistry()
    registry.register("plain", lambda job: None)
    assert registry.backoff_for("plain") is None  # the worker's default applies
    assert registry.backoff_for("unknown") is None


def test_a_rejected_registration_does_not_leave_a_backoff_behind() -> None:
    registry = TaskRegistry()
    registry.register("t", lambda job: None)
    with pytest.raises(ValueError, match="already registered"):
        registry.register("t", lambda job: None, backoff=Backoff())
    assert registry.backoff_for("t") is None
