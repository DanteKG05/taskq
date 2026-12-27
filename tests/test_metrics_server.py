"""`MetricsServer`: the worker's scrape endpoint (D045).

Every server binds port 0, so tests never collide, and every wait has a timeout, so
a regression fails instead of hanging. Nothing sleeps: a request returns when the
server has answered it, and `stop()` returns when its thread has gone.
"""

from __future__ import annotations

import logging
import socket
import threading
import uuid
from collections.abc import Iterator

import pytest
from http_utils import TIMEOUT, request
from thread_utils import join_taskq_threads

from taskq import AttemptMetrics, AttemptResult, Outcome, metrics_server
from taskq.metrics_server import DEFAULT_HOST, MetricsServer
from taskq.prometheus import CONTENT_TYPE, attempt_families, render


def _attempt(
    queue: str = "default", task: str = "send", outcome: Outcome = "succeeded", ms: float = 1.5
) -> AttemptResult:
    return AttemptResult(
        job_id=uuid.uuid4(),
        queue=queue,
        task=task,
        attempt=1,
        outcome=outcome,
        duration_ms=ms,
        error=None,
    )


@pytest.fixture
def metrics() -> AttemptMetrics:
    return AttemptMetrics()


@pytest.fixture
def server(metrics: AttemptMetrics) -> Iterator[MetricsServer]:
    with MetricsServer(metrics) as running:
        yield running
    assert join_taskq_threads(TIMEOUT) == []  # stop() already joined it


def test_it_serves_what_render_writes_for_the_totals(
    server: MetricsServer, metrics: AttemptMetrics
) -> None:
    # A name that needs every one of the format's escapes goes through the HTTP layer too.
    metrics(_attempt(queue='we"ird\\ \nqueue', ms=1500.0))
    metrics(_attempt(queue="mail", task="send", outcome="dead", ms=2.0))
    metrics(_attempt(queue="mail", task="send", outcome="dead", ms=3.0))

    status, headers, body = request(server.address)

    assert status == 200
    assert headers["Content-Type"] == CONTENT_TYPE == "text/plain; version=0.0.4; charset=utf-8"
    assert headers["Content-Length"] == str(len(body))
    assert body.decode() == render(attempt_families(metrics.snapshot()))
    assert 'taskq_attempts_total{queue="mail",task="send",outcome="dead"} 2\n' in body.decode()
    assert 'queue="we\\"ird\\\\ \\nqueue"' in body.decode()


def test_each_scrape_shows_the_attempts_finished_so_far(
    server: MetricsServer, metrics: AttemptMetrics
) -> None:
    line = 'taskq_attempts_total{queue="default",task="send",outcome="succeeded"}'
    assert line not in request(server.address)[2].decode()

    metrics(_attempt())
    assert f"{line} 1\n" in request(server.address)[2].decode()

    metrics(_attempt())
    assert f"{line} 2\n" in request(server.address)[2].decode()


def test_before_any_attempt_it_serves_the_families_without_samples(server: MetricsServer) -> None:
    status, _, body = request(server.address)

    assert status == 200
    assert body.decode() == render(attempt_families([]))
    assert body.decode().startswith("# HELP taskq_attempts_total ")


def test_a_query_string_is_ignored(server: MetricsServer) -> None:
    assert request(server.address, "/metrics?debug=1")[0] == 200


@pytest.mark.parametrize("path", ["/", "/metrics/", "/Metrics", "/healthz", "/m"])
def test_any_other_path_is_a_404(server: MetricsServer, path: str) -> None:
    assert request(server.address, path)[0] == 404


@pytest.mark.parametrize("method", ["HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"])
def test_only_get_is_allowed(server: MetricsServer, method: str) -> None:
    body = b"x" if method == "POST" else None
    status, headers, answer = request(server.address, method=method, body=body)

    assert status == 405
    assert headers["Allow"] == "GET"
    assert answer == b""


def test_the_response_does_not_name_the_python_version(server: MetricsServer) -> None:
    _, headers, _ = request(server.address)

    assert headers["Server"] == "taskq-metrics"


def test_a_lone_surrogate_in_a_name_does_not_fail_the_scrape(
    server: MetricsServer, metrics: AttemptMetrics
) -> None:
    # The in-memory backend accepts such a queue name; UTF-8 cannot encode it (D041).
    metrics(_attempt(queue="a\udcffb"))

    status, _, body = request(server.address)

    assert status == 200
    assert b'queue="a?b"' in body


def test_a_failure_while_rendering_is_a_500_and_the_next_scrape_works(
    server: MetricsServer, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def broken(families: object) -> str:
        raise RuntimeError("boom")

    monkeypatch.setattr(metrics_server, "render", broken)
    with caplog.at_level(logging.ERROR, logger="taskq.metrics_server"):
        status, _, body = request(server.address)
    assert status == 500
    assert b"boom" not in body  # the cause is in the log, not in the response
    assert [r.getMessage() for r in caplog.records] == ["rendering the metrics failed"]

    monkeypatch.undo()
    assert request(server.address)[0] == 200


def test_it_listens_on_the_loopback_address_unless_told_otherwise(metrics: AttemptMetrics) -> None:
    server = MetricsServer(metrics)
    try:
        host, port = server.address
        assert host == DEFAULT_HOST == "127.0.0.1"
        assert port > 0  # port 0 became a real one
    finally:
        server.stop()


def test_it_can_listen_on_another_address(metrics: AttemptMetrics) -> None:
    # The wildcard address is what a container needs; a scrape from loopback still works.
    with MetricsServer(metrics, host="0.0.0.0") as server:
        assert server.address[0] == "0.0.0.0"
        assert request(("127.0.0.1", server.address[1]))[0] == 200


def test_an_address_in_use_is_an_error_when_the_server_is_created(
    metrics: AttemptMetrics,
) -> None:
    with socket.socket() as taken:
        taken.bind((DEFAULT_HOST, 0))
        taken.listen()
        port = taken.getsockname()[1]

        with pytest.raises(OSError, match="in use"):
            MetricsServer(metrics, port=port)

        # The socket that holds the port was not disturbed.
        with socket.create_connection((DEFAULT_HOST, port), timeout=TIMEOUT):
            pass
    assert join_taskq_threads(TIMEOUT) == []  # a failed bind starts no thread


def test_stop_ends_the_thread_and_frees_the_port(metrics: AttemptMetrics) -> None:
    server = MetricsServer(metrics)
    server.start()
    address = server.address
    assert request(address)[0] == 200

    server.stop()

    assert join_taskq_threads(TIMEOUT) == []
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(address, timeout=TIMEOUT)
    # The port can be bound again at once.
    MetricsServer(metrics, port=address[1]).stop()


def test_stop_is_safe_to_repeat_and_to_call_without_start(metrics: AttemptMetrics) -> None:
    unused = MetricsServer(metrics)
    unused.stop()  # must not wait for a serving loop that never began
    unused.stop()

    used = MetricsServer(metrics)
    used.start()
    used.stop()
    used.stop()


def test_a_server_cannot_be_started_twice_or_after_it_stopped(metrics: AttemptMetrics) -> None:
    with (
        MetricsServer(metrics) as server,
        pytest.raises(RuntimeError, match="only be started once"),
    ):
        server.start()
    with pytest.raises(RuntimeError, match="only be started once"):
        server.start()


def test_leaving_the_block_stops_the_server_even_when_it_raises(metrics: AttemptMetrics) -> None:
    with pytest.raises(ValueError, match="inside"), MetricsServer(metrics) as server:
        address = server.address
        raise ValueError("inside")

    with pytest.raises(ConnectionRefusedError):
        socket.create_connection(address, timeout=TIMEOUT)


def test_a_client_that_sends_nothing_does_not_hold_up_a_scrape(server: MetricsServer) -> None:
    with socket.create_connection(server.address, timeout=TIMEOUT):
        # This connection is open and silent while a scrape is made on another one.
        assert request(server.address)[0] == 200


def test_a_silent_client_is_dropped_after_the_client_timeout(
    server: MetricsServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(metrics_server._Handler, "timeout", 0.2)

    with socket.create_connection(server.address, timeout=TIMEOUT) as silent:
        # The server gives up on the request and closes the connection: an empty read, not
        # the 10 s timeout of this socket.
        assert silent.recv(1) == b""


def test_scrapes_made_while_attempts_are_reported_are_always_whole(
    server: MetricsServer, metrics: AttemptMetrics
) -> None:
    reporters = 4
    each = 200
    barrier = threading.Barrier(reporters + 1, timeout=TIMEOUT)

    def report() -> None:
        barrier.wait()
        for _ in range(each):
            metrics(_attempt())

    threads = [threading.Thread(target=report) for _ in range(reporters)]
    for thread in threads:
        thread.start()
    barrier.wait()
    counts = []
    while any(thread.is_alive() for thread in threads):
        status, _, body = request(server.address)
        assert status == 200
        text = body.decode()
        total = _count(text, "taskq_attempts_total")
        # The counter and the summary's count are taken from one snapshot (D033).
        assert total == _count(text, "taskq_attempt_duration_seconds_count")
        counts.append(total)
    for thread in threads:
        thread.join(TIMEOUT)

    assert counts == sorted(counts)  # only ever grows
    assert _count(request(server.address)[2].decode(), "taskq_attempts_total") == reporters * each


def _count(text: str, name: str) -> int:
    """The value of `name{queue="default",task="send",outcome="succeeded"}`, 0 before the first."""
    prefix = f'{name}{{queue="default",task="send",outcome="succeeded"}} '
    values = [int(line[len(prefix) :]) for line in text.splitlines() if line.startswith(prefix)]
    return values[0] if values else 0
