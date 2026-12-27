"""A scrape endpoint for a worker process: `GET /metrics` with its attempt totals (D045).

`python -m taskq worker --metrics-port N` starts one. It serves what
`taskq.prometheus.render` writes for an `AttemptMetrics` (D033, D036) and nothing
else, on the standard library's HTTP server. It has no authentication, so it
binds `127.0.0.1` unless told otherwise.

    server = MetricsServer(metrics, port=9100)   # raises OSError if it cannot bind
    with server:                                 # serves on a thread until the block ends
        ...
"""

from __future__ import annotations

import http.server
import logging
import threading
from types import TracebackType
from typing import Self

from taskq.metrics import AttemptMetrics
from taskq.prometheus import CONTENT_TYPE, attempt_families, render

logger = logging.getLogger(__name__)

#: Where the endpoint listens unless told otherwise: only this machine can scrape it.
DEFAULT_HOST = "127.0.0.1"

#: How often the serving loop looks for a stop request, so `stop()` takes at most this long.
_POLL_INTERVAL = 0.1

#: Seconds a connection may sit silent before it is dropped, so a client that connects and
#: never sends a request does not hold a thread for ever.
_CLIENT_TIMEOUT = 10.0


class _Server(http.server.ThreadingHTTPServer):
    # A thread per request, so one slow scrape does not hold up the others, and no thread
    # keeps the process (or `server_close`) waiting.
    daemon_threads = True

    def __init__(self, address: tuple[str, int], metrics: AttemptMetrics) -> None:
        self.metrics = metrics
        super().__init__(address, _Handler)  # binds and listens; raises OSError on failure


class _Handler(http.server.BaseHTTPRequestHandler):
    server: _Server
    timeout = _CLIENT_TIMEOUT
    server_version = "taskq-metrics"

    def version_string(self) -> str:
        # The default adds the Python version, which whoever can reach the port need not know.
        return self.server_version

    def do_GET(self) -> None:
        # A query string is ignored (a scrape config may add parameters).
        if self.path.partition("?")[0] != "/metrics":
            self.send_error(404)
            return
        try:
            text = render(attempt_families(self.server.metrics.snapshot()))
            # "replace": a lone surrogate in a queue or task name cannot be encoded, and one
            # such name should not turn every scrape into an error (D041).
            body = text.encode("utf-8", errors="replace")
        except Exception:
            logger.exception("rendering the metrics failed")
            self.send_error(500)
            return
        self.send_response(200)
        self.send_header("Content-Type", CONTENT_TYPE)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _method_not_allowed(self) -> None:
        self.send_response(405)
        self.send_header("Allow", "GET")
        self.send_header("Content-Length", "0")
        self.end_headers()

    do_HEAD = do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = _method_not_allowed

    def log_message(self, format: str, *args: object) -> None:
        # Nothing: the default writes a line to stderr for every request, which would fill
        # the worker's log every scrape interval, and a request line is chosen by whoever
        # can reach the port (D045).
        pass


class MetricsServer:
    """Serves `GET /metrics` for `metrics` on `host:port` from a background thread.

    The socket is bound and listening when the object is created, so an address that is
    taken (or a host that cannot be bound) raises `OSError` there, before anything has
    started; `port=0` takes a free port, which `address` then tells. `start()` begins
    answering, `stop()` ends it and releases the port; both are for the thread that
    created the server. A server runs once: it cannot be started again after `stop()`.
    """

    def __init__(self, metrics: AttemptMetrics, *, host: str = DEFAULT_HOST, port: int = 0) -> None:
        self._server = _Server((host, port), metrics)
        self._thread: threading.Thread | None = None
        self._stopped = False

    @property
    def address(self) -> tuple[str, int]:
        """The host and port the socket is bound to (the real port when 0 was asked for)."""
        host, port = self._server.server_address[:2]
        return str(host), int(port)

    def start(self) -> None:
        """Start answering requests on a daemon thread."""
        if self._thread is not None or self._stopped:
            raise RuntimeError("a MetricsServer can only be started once")
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": _POLL_INTERVAL},
            name="taskq-metrics",
            daemon=True,
        )
        self._thread.start()
        host, port = self.address
        logger.info("metrics server listening", extra={"host": host, "port": port})

    def stop(self) -> None:
        """Stop answering and close the socket; safe to call again, or without `start()`."""
        if self._stopped:
            return
        self._stopped = True
        if self._thread is not None:
            # `shutdown()` waits for the serving loop to leave, which it can do only once the
            # loop has begun; with no thread started there would be nothing to wait for.
            self._server.shutdown()
            self._thread.join()
        self._server.server_close()

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.stop()
