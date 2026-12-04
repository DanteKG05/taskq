"""Admin HTTP API: `create_app(backend, token=...)` returns a FastAPI app (D022, D023).

    GET /healthz        200 {"status": "ok"}: the process is serving requests
    GET /jobs/{job_id}  the job as `job_to_dict`; 404 if there is no such job,
                        422 if `job_id` is not a UUID

Needs the optional `api` extra (from a checkout, `pip install -e ".[api]"`).
`taskq` itself does not import this module, so the core library works without
FastAPI.

Every request except `GET /healthz` must send `Authorization: Bearer <token>`,
or it is answered 401 before it reaches a route or the backend. The check is
made before routing, so it covers routes added later. It can be turned off
(`allow_unauthenticated=True`) when something in front of the app
authenticates.
"""

from __future__ import annotations

import hashlib
import hmac
import re
import uuid

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from starlette.datastructures import Headers
from starlette.routing import BaseRoute, Match
from starlette.types import ASGIApp, Receive, Scope, Send
from starlette.websockets import WebSocketClose

from taskq.backend import Backend
from taskq.job import job_to_dict


def create_app(
    backend: Backend, *, token: str | None = None, allow_unauthenticated: bool = False
) -> FastAPI:
    """Return an app that serves the jobs in `backend`.

    Pass exactly one of `token`, the shared secret clients must send as a bearer
    token, or `allow_unauthenticated=True`, which serves every job to whoever can
    reach the app. Raises `ValueError` otherwise, or if the token is empty or has
    characters other than printable ASCII without spaces, so that a missing or
    mangled secret stops the application at startup.

    Serve it with any ASGI server. The backend is shared by concurrent
    requests, so it must be thread-safe, as `PostgresBackend` and
    `InMemoryBackend` are.
    """
    if (token is None) != (allow_unauthenticated is True):  # both, or neither
        raise ValueError("pass either token=... or allow_unauthenticated=True")
    # The message must not quote the token: it may end up in a log.
    if token is not None and not re.fullmatch(r"[!-~]+", token):
        raise ValueError("token must be non-empty printable ASCII without spaces")

    # The interactive docs pages are off: they load their scripts from a public
    # CDN into the admin's browser. The schema stays at /openapi.json.
    app = FastAPI(title="taskq admin", docs_url=None, redoc_url=None)

    # `async def`, so it answers on the event loop even when every worker thread
    # is stuck waiting for the database. It deliberately does not ask the backend.
    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    if token is not None:
        # Picked by its handler, not by position: whatever this is goes unauthenticated.
        health_route = next(
            route
            for route in app.router.routes
            if isinstance(route, APIRoute) and route.endpoint is healthz
        )
        # Only the digest is kept: Starlette's repr of a middleware shows its arguments.
        app.add_middleware(
            _RequireBearerToken,
            token_digest=hashlib.sha256(token.encode("ascii")).digest(),
            public=health_route,
        )

    # Plain `def`, so FastAPI runs it on a worker thread: backend calls block.
    @app.get("/jobs/{job_id}", responses={404: {"description": "No job with this id"}})
    def get_job(job_id: uuid.UUID) -> JSONResponse:
        job = backend.get(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail=f"no job {job_id}")
        # A response object, so FastAPI sends job_to_dict's output as it is
        # instead of re-serializing it through a response model.
        return JSONResponse(job_to_dict(job))

    return app


class _RequireBearerToken:
    """ASGI middleware that lets through only requests carrying the token, or for `public`.

    Middleware rather than a route dependency: it runs before routing and before a
    request body is read, so no route has to ask for it.
    """

    def __init__(self, app: ASGIApp, *, token_digest: bytes, public: BaseRoute) -> None:
        self._app = app
        self._token_digest = token_digest
        self._public = public

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        # "lifespan" is the server starting or stopping the app, not a client.
        # The public route is asked whether it matches, rather than the path being
        # compared here, so this agrees with the router under any root_path.
        if (
            scope["type"] == "lifespan"
            or self._public.matches(scope)[0] is Match.FULL
            or self._has_token(scope)
        ):
            await self._app(scope, receive, send)
        elif scope["type"] == "websocket":
            await WebSocketClose(code=1008)(scope, receive, send)  # policy violation
        else:
            response = JSONResponse(
                {"detail": "missing or invalid bearer token"},
                status_code=401,
                headers={"WWW-Authenticate": "Bearer"},
            )
            await response(scope, receive, send)

    def _has_token(self, scope: Scope) -> bool:
        header = Headers(scope=scope).get("authorization", "")
        scheme, _, credential = header.partition(" ")
        # Headers decodes as latin-1, so this gets the bytes that were sent. Comparing
        # digests in constant time reveals neither the token nor its length.
        presented = hashlib.sha256(credential.lstrip(" ").encode("latin-1")).digest()
        return scheme.lower() == "bearer" and hmac.compare_digest(presented, self._token_digest)
