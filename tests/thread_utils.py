"""Helpers for tests that clean up the threads a worker pool leaves behind."""

from __future__ import annotations

import threading
import time

_NOT_STARTED = "cannot join thread before it is started"


def join_taskq_threads(timeout: float) -> list[threading.Thread]:
    """Wait for every `taskq-*` thread to finish, and return the threads it waited for.

    `threading.enumerate()` also lists a thread that `start()` has not finished
    starting, and `Thread.join()` on one raises "cannot join thread before it is
    started". Starting takes microseconds, so such a thread is retried until it
    is joinable. Every other error, and a thread that is still alive after
    `timeout` seconds, is left to the caller to see (the thread stays alive).
    """
    joined = []
    for thread in threading.enumerate():
        if not thread.name.startswith("taskq-"):
            continue
        deadline = time.monotonic() + timeout
        while True:
            try:
                thread.join(max(0.0, deadline - time.monotonic()))
                break
            except RuntimeError as exc:
                if str(exc) != _NOT_STARTED or time.monotonic() >= deadline:
                    raise
                time.sleep(0.001)
        joined.append(thread)
    return joined
