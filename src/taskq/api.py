"""Admin HTTP API: `create_app(backend, token=...)` returns a FastAPI app (D022-D024).

    GET /healthz        200 {"status": "ok"}: the process is serving requests
    GET /jobs/{job_id}  the job as `job_to_dict`; 404 if there is no such job,
                        422 if `job_id` is not a UUID
    POST /jobs          enqueue a job: 201 with the new job; 200 with the stored job
                        if its idempotency key is taken (nothing added); 422 if a
                        job cannot be made from the body (nothing stored)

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
import math
import re
import uuid
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field
from starlette.datastructures import Headers
from starlette.routing import BaseRoute, Match
from starlette.types import ASGIApp, Receive, Scope, Send
from starlette.websockets import WebSocketClose

from taskq.backend import Backend
from taskq.job import MAX_PRIORITY, Job, _require_storable_text, job_to_dict

# Longest queue name `POST /jobs` accepts, in characters. Postgres keeps the queue
# in two btree indexes (claim, and idempotency key), whose entries must stay under
# about 2.7 kB: 255 characters of queue and 255 of key are at most 2040 bytes.
MAX_QUEUE_LENGTH = 255

# How deeply objects and arrays may nest in a payload, counting the payload itself.
# Storing a job and sending it back both recurse over the payload, so without a
# limit a deep one could be accepted and then fail with a 500.
MAX_PAYLOAD_DEPTH = 100

# `max_attempts` is a Postgres `integer`, the same range as `priority`.
_MAX_ATTEMPTS = MAX_PRIORITY


class EnqueueRequest(BaseModel):
    """The body of `POST /jobs`: the fields of a `Job` that its producer chooses.

    Strict, so `"3"` is not taken for 3, and closed, so a misspelled field is
    refused instead of silently leaving its default.
    """

    model_config = ConfigDict(strict=True, extra="forbid")

    task: str
    queue: str = Field(Job.queue, max_length=MAX_QUEUE_LENGTH)
    payload: dict[str, Any] = Field(default_factory=dict)
    max_attempts: int = Field(Job.max_attempts, le=_MAX_ATTEMPTS)
    priority: int = Job.priority
    idempotency_key: str | None = Job.idempotency_key


def create_app(
    backend: Backend, *, token: str | None = None, allow_unauthenticated: bool = False
) -> FastAPI:
    """Return an app that reads and enqueues the jobs in `backend`.

    Pass exactly one of `token`, the shared secret clients must send as a bearer
    token, or `allow_unauthenticated=True`, which lets whoever can reach the app
    read every job and enqueue new ones. Raises `ValueError` otherwise, or if the
    token is empty or has characters other than printable ASCII without spaces,
    so that a missing or mangled secret stops the application at startup.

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

    @app.post(
        "/jobs",
        status_code=201,
        responses={
            200: {"description": "The idempotency key is taken: its job; nothing was added"},
            201: {"description": "The job was added"},
        },
    )
    def enqueue_job(body: EnqueueRequest) -> JSONResponse:
        try:
            job = _new_job(body)
        except ValueError as exc:
            # The same 422 as for a body of the wrong shape.
            raise RequestValidationError(
                [{"type": "value_error", "loc": ("body",), "msg": str(exc)}]
            ) from None
        stored = backend.enqueue(job)
        # Another id means the key's job was returned instead (D014).
        return JSONResponse(job_to_dict(stored), status_code=201 if stored.id == job.id else 200)

    # FastAPI's own 422 quotes the rejected input back. NaN or a lone surrogate in
    # it cannot be written as JSON, which would turn the 422 into a 500.
    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = [
            {
                "type": error["type"],
                "loc": [_printable(part) for part in error["loc"]],
                "msg": error["msg"],
            }
            for error in exc.errors()
        ]
        return JSONResponse({"detail": errors}, status_code=422)

    return app


def _new_job(body: EnqueueRequest) -> Job:
    """The job `body` asks for; ValueError if `Job` or Postgres would not take it."""
    # `Job` checks idempotency_key itself; these gaps are #20 and #38.
    _require_storable_text(body.task, "task")
    _require_storable_text(body.queue, "queue")
    _require_storable_payload(body.payload)
    return Job(
        task=body.task,
        queue=body.queue,
        payload=body.payload,
        max_attempts=body.max_attempts,
        priority=body.priority,
        idempotency_key=body.idempotency_key,
    )


def _require_storable_payload(payload: dict[str, Any]) -> None:
    """Raise ValueError unless `payload`, as parsed from JSON, can be stored and sent back.

    The parser accepts what Postgres `jsonb` and a JSON response cannot hold: NaN,
    Infinity (also from a number like 1e999), NUL and lone surrogates.
    """
    # A list of values still to check, not recursion: the client chooses the depth.
    pending: list[tuple[object, int]] = [(payload, 1)]
    while pending:
        value, depth = pending.pop()
        if isinstance(value, str):
            _require_storable_text(value, "payload strings")
        elif isinstance(value, float) and not math.isfinite(value):
            raise ValueError("payload numbers must be finite")
        elif isinstance(value, dict | list):
            if depth > MAX_PAYLOAD_DEPTH:
                raise ValueError(f"payload must not nest more than {MAX_PAYLOAD_DEPTH} deep")
            children = [*value.keys(), *value.values()] if isinstance(value, dict) else value
            pending.extend((child, depth + 1) for child in children)


def _printable(part: str | int) -> str | int:
    """A piece of an error's location, which may be a field name the client made up."""
    if isinstance(part, int):
        return part
    return part.encode("utf-8", "backslashreplace").decode("utf-8")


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
