"""Helpers for tests that clean up the threads a worker pool leaves behind."""

from __future__ import annotations

import logging
import threading
import time

logger = logging.getLogger(__name__)

# The text of the RuntimeError that CPython's `Thread.join` raises for a thread
# whose `start()` has not finished. It has no exception type of its own, so the
# text is the only way to tell it apart; the retry matches a fragment of it.
_NOT_STARTED = "before it is started"


def join_taskq_threads(timeout: float) -> list[threading.Thread]:
    """Wait for every `taskq-*` thread to finish, and return the threads it waited for.

    `threading.enumerate()` also lists a thread that `start()` has not finished
    starting, and `Thread.join()` on one raises "cannot join thread before it is
    started". Starting takes microseconds, so such a thread is retried until it
    is joinable, and each retry is logged with the thread's name so that a
    flaky run names the thread that was caught. `timeout` applies to each
    thread separately, as it did in the loops this replaces. Every other
    error, and a thread that is still alive after its `timeout` seconds, is
    left to the caller to see (the thread stays alive).
    """
    joined = []
    for thread in threading.enumerate():
        if not thread.name.startswith("taskq-"):
            continue
        deadline = time.monotonic() + timeout
        logged = False
        while True:
            try:
                thread.join(max(0.0, deadline - time.monotonic()))
                break
            except RuntimeError as exc:
                if _NOT_STARTED not in str(exc) or time.monotonic() >= deadline:
                    raise
                if not logged:
                    logger.warning("joining %s before it finished starting: %s", thread.name, exc)
                    logged = True
                time.sleep(0.001)
        joined.append(thread)
    return joined
