from __future__ import annotations

import pytest

from taskq import Job, TaskRegistry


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
