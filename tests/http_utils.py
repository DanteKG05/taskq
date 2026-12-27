"""A minimal HTTP client for tests of the worker's metrics endpoint.

`http.client` talks to the address it is given and never to a proxy, which
`urllib` would pick up from the environment (a sandbox's `HTTP_PROXY`, say).
"""

from __future__ import annotations

import http.client

TIMEOUT = 10.0


def request(
    address: tuple[str, int], path: str = "/metrics", method: str = "GET", body: bytes | None = None
) -> tuple[int, http.client.HTTPMessage, bytes]:
    """Send one request to `address`; return the status, the headers and the body."""
    conn = http.client.HTTPConnection(address[0], address[1], timeout=TIMEOUT)
    try:
        conn.request(method, path, body=body)
        response = conn.getresponse()
        return response.status, response.msg, response.read()
    finally:
        conn.close()
