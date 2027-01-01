"""Admin HTTP API: `create_app(backend, token=...)` returns a FastAPI app (D022-D024).

    GET /healthz        200 {"status": "ok"}: the process is serving requests
    GET /readyz         200 {"status": "ready"} if the backend can be reached, 503
                        {"status": "unavailable"} if not (D050); needs the token
    GET /jobs/{job_id}  the job as `job_to_dict`; 404 if there is no such job,
                        422 if `job_id` is not a UUID
    GET /jobs/dead      the dead jobs, newest first, as an array of `job_to_dict`
                        (`?queue=` and `?limit=`, 1 to 1000, default 100)
    POST /jobs/dead/redrive
                        send up to `?limit=` dead jobs (newest first, of `?queue=` or
                        every queue) back to the queue in one step; 200 with
                        {"redriven": N} (D042)
    POST /jobs/{job_id}/redrive
                        send a dead job back to the queue with fresh attempts and
                        return it; 404 if there is no such job, 409 if it is not dead
    POST /jobs          enqueue a job: 201 with the new job; 200 with the stored job
                        if its idempotency key is taken (nothing added); 422 if a
                        job cannot be made from the body (nothing stored)
    PUT /queues/{queue}/rate-limit
                        body {"rate", "burst"}: cap how fast the queue's jobs are
                        claimed (D026); 200 with {"queue", "rate", "burst"}; 422 for
                        a limit `RateLimit` refuses
    GET /queues/{queue}/rate-limit
                        the same shape; 404 if the queue has no limit
    DELETE /queues/{queue}/rate-limit
                        lift the limit; 204, also if there was none (D027)
    GET /metrics        job counts as `taskq_jobs{queue,status}` and the age of each
                        queue's oldest due job as `taskq_oldest_due_age_seconds{queue}`,
                        in the Prometheus text format, from a count that is at most
                        `stats_cache_seconds` old (D041, D046)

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
import logging
import math
import re
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Annotated, Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi import Path as PathParam
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, ValidationInfo, field_validator
from starlette.datastructures import Headers
from starlette.routing import BaseRoute, Match
from starlette.types import ASGIApp, Receive, Scope, Send
from starlette.websockets import WebSocketClose

from taskq.backend import Backend, NotDeadError, oldest_due_ages
from taskq.job import (
    MAX_ATTEMPTS_LIMIT,
    MAX_IDEMPOTENCY_KEY_LENGTH,
    MAX_PRIORITY,
    MAX_QUEUE_LENGTH,
    MIN_PRIORITY,
    Job,
    JobStatus,
    job_to_dict,
    require_storable_text,
)
from taskq.prometheus import CONTENT_TYPE, job_families, oldest_due_age_families, render
from taskq.ratelimit import MAX_BURST, RateLimit, rate_limit_to_dict

logger = logging.getLogger(__name__)

# How deeply objects and arrays may nest in a payload, counting the payload itself.
# Storing a job and sending it back both recurse over the payload, so without a
# limit a deep one could be accepted and then fail with a 500.
MAX_PAYLOAD_DEPTH = 100

# `GET /jobs/dead` returns this many jobs unless `?limit=` says otherwise (the default
# of `Backend.list_dead`, as for `python -m taskq dead`), and at most MAX.
DEAD_LIMIT_DEFAULT = 100
DEAD_LIMIT_MAX = 1000

# The `?queue=` and `?limit=` of `GET /jobs/dead` and `POST /jobs/dead/redrive` (D025, D042).
_DeadQueueFilter = Annotated[str | None, Query(max_length=MAX_QUEUE_LENGTH)]
_DeadLimit = Annotated[int, Query(ge=1, le=DEAD_LIMIT_MAX)]

# How long `GET /metrics` reuses the job counts, unless `stats_cache_seconds` says otherwise.
# Each count reads the whole jobs table (D029), and a Prometheus server scrapes every 15 s
# to a minute, so most scrapes within a few seconds of each other share one count.
STATS_CACHE_SECONDS = 10.0


class EnqueueRequest(BaseModel):
    """The body of `POST /jobs`: the fields of a `Job` that its producer chooses.

    Strict, so `"3"` is not taken for 3, and closed, so a misspelled field is
    refused instead of silently leaving its default. `Job`'s limits are repeated
    here so that a 422 names the field and the OpenAPI schema lists them. The
    payload's contents are checked by the route, not here.
    """

    model_config = ConfigDict(strict=True, extra="forbid")

    task: str = Field(min_length=1)
    queue: str = Field(Job.queue, max_length=MAX_QUEUE_LENGTH)
    payload: dict[str, Any] = Field(default_factory=dict)
    max_attempts: int = Field(Job.max_attempts, ge=1, le=MAX_ATTEMPTS_LIMIT)
    priority: int = Field(Job.priority, ge=MIN_PRIORITY, le=MAX_PRIORITY)
    idempotency_key: str | None = Field(
        Job.idempotency_key, min_length=1, max_length=MAX_IDEMPOTENCY_KEY_LENGTH
    )

    # `Job` checks these characters too (D038); the model repeats it so that a 422 names the field.
    @field_validator("task", "queue", "idempotency_key")
    @classmethod
    def _storable(cls, value: str | None, info: ValidationInfo) -> str | None:
        if value is not None:
            require_storable_text(value, str(info.field_name))
        return value

    def new_job(self) -> Job:
        """A `Job` with these fields; ValueError if `Job` refuses them."""
        return Job(
            task=self.task,
            queue=self.queue,
            payload=self.payload,
            max_attempts=self.max_attempts,
            priority=self.priority,
            idempotency_key=self.idempotency_key,
        )


class RateLimitRequest(BaseModel):
    """The body of `PUT /queues/{queue}/rate-limit`: the two fields of a `RateLimit`.

    Strict and closed like `EnqueueRequest`. NaN, Infinity and `1e999` are refused
    here, so the 422 names the field; `RateLimit` still has the last word. Keep the
    bounds in step with `RateLimit`: `test_a_limit_that_ratelimit_refuses_is_422...`
    in tests/test_api_rate_limit.py is the guard.
    """

    model_config = ConfigDict(strict=True, extra="forbid")

    rate: float = Field(gt=0, allow_inf_nan=False)
    burst: int = Field(ge=1, le=MAX_BURST)


@dataclass(frozen=True)
class _Snapshot:
    """What one refresh of `_CachedCounts` read: job counts and, for the same queues, ages."""

    jobs: Mapping[str, Mapping[JobStatus, int]]
    ages: Mapping[str, timedelta]


class _CachedCounts:
    """`backend.stats()` and the age of each listed queue's oldest due job, kept for `ttl` seconds.

    One lock covers both the check and the refresh, so when many scrapes arrive
    after the count has expired, one asks the backend and the rest wait for its
    answer instead of each reading the whole jobs table. The queue names for the
    age probes come from that `stats()`, so a scrape never lists them again
    (D034); the ages are as old as the counts. The probes run one after another,
    each on its own connection (D007), so a refresh takes as many round trips as
    there are queues plus one, and the scrapes waiting on the lock wait for all of
    them. A failed `stats()` or probe is not kept: the next caller asks again. The
    result is shared, so callers must not change it.
    """

    def __init__(self, backend: Backend, ttl: float, clock: Callable[[], float]) -> None:
        self._backend = backend
        self._ttl = ttl
        self._clock = clock
        self._lock = threading.Lock()
        self._counted_at: float | None = None
        self._snapshot = _Snapshot({}, {})

    def get(self) -> _Snapshot:
        with self._lock:
            if self._counted_at is None or self._clock() - self._counted_at >= self._ttl:
                jobs = self._backend.stats()
                # Kept only when both succeeded, so a failed probe does not leave new counts
                # next to ages from an earlier refresh. `oldest_due_ages` takes the queue
                # names from the keys of `jobs`: the count names them, nothing lists them again.
                self._snapshot = _Snapshot(jobs, oldest_due_ages(self._backend, jobs))
                # After the calls, not before: a slow count is as fresh as it ends.
                self._counted_at = self._clock()
            return self._snapshot


def _cache_seconds(value: object) -> float:
    """`stats_cache_seconds` as a float; ValueError unless it is a finite number, 0 or more."""
    # Not a bool, which is an int. An int too large for a float (10**400) is refused too.
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError("stats_cache_seconds must be a finite number, 0 or more")
    try:
        seconds = float(value)
    except OverflowError:
        seconds = math.inf
    # `0 <= x` is false for NaN. Infinity would keep the first count for ever.
    if not 0 <= seconds < math.inf:
        raise ValueError("stats_cache_seconds must be a finite number, 0 or more")
    return seconds


def create_app(
    backend: Backend,
    *,
    token: str | None = None,
    allow_unauthenticated: bool = False,
    stats_cache_seconds: float = STATS_CACHE_SECONDS,
    clock: Callable[[], float] = time.monotonic,
) -> FastAPI:
    """Return an app that reads, enqueues and re-drives the jobs in `backend`.

    Pass exactly one of `token`, the shared secret clients must send as a bearer
    token, or `allow_unauthenticated=True`, which lets whoever can reach the app
    read every job (dead ones included), enqueue new ones and re-drive dead ones.
    Raises `ValueError` otherwise, or if the token is empty or has characters
    other than printable ASCII without spaces, so that a missing or mangled
    secret stops the application at startup.

    `GET /metrics` counts jobs with `backend.stats()`, which reads the whole jobs
    table on Postgres, and asks `backend.oldest_due_age` of each queue it lists, so
    it reuses both for `stats_cache_seconds` (0: count on every request). `clock`
    returns seconds from a monotonic clock; tests pass a fake one.

    Serve it with any ASGI server. The backend is shared by concurrent
    requests, so it must be thread-safe, as `PostgresBackend` and
    `InMemoryBackend` are.
    """
    if (token is None) != (allow_unauthenticated is True):  # both, or neither
        raise ValueError("pass either token=... or allow_unauthenticated=True")
    cache_ttl = _cache_seconds(stats_cache_seconds)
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

    # The job routes are plain `def`, so FastAPI runs them on a worker thread:
    # backend calls block.

    # Readiness, as opposed to `/healthz`'s liveness (D050): it does ask the backend, so it
    # can say the database is down. Behind the token like every route but `/healthz`. The
    # answer never includes the exception: a connection string may be in its text. It goes
    # to the log instead. A hung database holds this thread for `Backend.ping`'s bounded
    # time, not longer.
    @app.get(
        "/readyz",
        responses={503: {"description": "The backend cannot be reached"}},
    )
    def readyz() -> JSONResponse:
        try:
            backend.ping()
        except Exception:
            logger.warning("readiness check failed: the backend cannot be reached", exc_info=True)
            return JSONResponse({"status": "unavailable"}, status_code=503)
        return JSONResponse({"status": "ready"})

    # Declared before `/jobs/{job_id}`: routes match in order, and that one would
    # take "dead" for a job id and answer 422. An empty `?queue=` names the queue
    # "" (as enqueue would), it does not mean "every queue": leave the parameter out.
    @app.get("/jobs/dead")
    def list_dead_jobs(
        queue: _DeadQueueFilter = None, limit: _DeadLimit = DEAD_LIMIT_DEFAULT
    ) -> JSONResponse:
        _require_storable_queue_filter(queue)
        return JSONResponse([job_to_dict(job) for job in backend.list_dead(queue, limit=limit)])

    # Also before `/jobs/{job_id}/redrive`, which would take "dead" for a job id and answer
    # 422. The parameters and their checks are `GET /jobs/dead`'s. The route takes no body,
    # so nothing in the app stops a cross-site form post from making it: see D042.
    @app.post("/jobs/dead/redrive")
    def redrive_dead_jobs(
        queue: _DeadQueueFilter = None, limit: _DeadLimit = DEAD_LIMIT_DEFAULT
    ) -> JSONResponse:
        _require_storable_queue_filter(queue)
        # Fewer than `limit`, even 0, does not prove that no dead job is left: Postgres skips
        # rows another call holds (D039).
        return JSONResponse({"redriven": backend.redrive_dead(queue, limit=limit)})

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
            200: {
                "description": "The idempotency key is taken: its job; nothing was added",
                "content": {"application/json": {"schema": {}}},
            },
            201: {"description": "The job was added"},
            400: {"description": "The body could not be decoded"},
        },
    )
    def enqueue_job(body: EnqueueRequest) -> JSONResponse:
        # Not a validator on the model: this walks the whole payload, and FastAPI
        # validates the model on the event loop.
        try:
            _require_storable_payload(body.payload)
        except ValueError as exc:
            raise _refusal(exc, "body", "payload") from None
        try:
            job = body.new_job()
        except ValueError as exc:  # a rule of `Job`'s that the model does not repeat
            raise _refusal(exc, "body") from None
        stored = backend.enqueue(job)
        # Another id means the key's job was returned instead (D014).
        return JSONResponse(job_to_dict(stored), status_code=201 if stored.id == job.id else 200)

    @app.post(
        "/jobs/{job_id}/redrive",
        responses={
            404: {"description": "No job with this id"},
            409: {"description": "The job is not dead; nothing was changed"},
        },
    )
    def redrive_job(job_id: uuid.UUID) -> JSONResponse:
        try:
            job = backend.redrive(job_id)
        except KeyError:
            raise HTTPException(status_code=404, detail=f"no job {job_id}") from None
        except NotDeadError as exc:
            # Never dead, or another request got there first. The message names the status.
            raise HTTPException(status_code=409, detail=str(exc)) from None
        return JSONResponse(job_to_dict(job))

    # `{queue:path}`: a queue name may contain "/", which a plain `{queue}` would not
    # match. The suffix is fixed, so the name is whatever lies between the two parts.
    @app.put(
        "/queues/{queue:path}/rate-limit",
        responses={200: {"description": "The limit the queue now has"}},
    )
    def set_queue_rate_limit(
        queue: Annotated[str, PathParam(max_length=MAX_QUEUE_LENGTH)], body: RateLimitRequest
    ) -> JSONResponse:
        _require_queue_name(queue)
        try:
            limit = RateLimit(rate=body.rate, burst=body.burst)
        except ValueError as exc:  # a rule of `RateLimit`'s that the model does not repeat
            raise _refusal(exc, "body") from None
        # The backend keeps the bucket's tokens when the same limit is set again (D026).
        backend.set_rate_limit(queue, limit)
        return JSONResponse(rate_limit_to_dict(queue, limit))

    @app.get(
        "/queues/{queue:path}/rate-limit",
        responses={404: {"description": "The queue has no rate limit"}},
    )
    def get_queue_rate_limit(
        queue: Annotated[str, PathParam(max_length=MAX_QUEUE_LENGTH)],
    ) -> JSONResponse:
        _require_queue_name(queue)
        limit = backend.get_rate_limit(queue)
        if limit is None:
            raise HTTPException(status_code=404, detail=f"queue {queue!r} has no rate limit")
        return JSONResponse(rate_limit_to_dict(queue, limit))

    @app.delete(
        "/queues/{queue:path}/rate-limit",
        status_code=204,
        responses={204: {"description": "The queue has no rate limit now"}},
    )
    def clear_queue_rate_limit(
        queue: Annotated[str, PathParam(max_length=MAX_QUEUE_LENGTH)],
    ) -> Response:
        _require_queue_name(queue)
        backend.set_rate_limit(queue, None)
        return Response(status_code=204)

    counts_cache = _CachedCounts(backend, cache_ttl, clock)

    # The scrape target of a Prometheus server. A queue with no jobs has no series, and
    # the counts and ages can be `stats_cache_seconds` old (D041, D046). A failure in
    # `stats()` or in an age probe is a 500, which a Prometheus server records as a failed
    # scrape (`up` 0).
    @app.get("/metrics")
    def metrics() -> Response:
        snapshot = counts_cache.get()
        text = render(job_families(snapshot.jobs) + oldest_due_age_families(snapshot.ages))
        # `replace`: the in-memory backend accepts a queue name with a lone surrogate
        # that no UTF-8 text can hold (D036); Postgres cannot store one.
        return Response(
            text.encode("utf-8", errors="replace"),
            headers={"Content-Type": CONTENT_TYPE},
        )

    # FastAPI's own 422 includes the rejected input. NaN or a lone surrogate in it
    # cannot be written as JSON, which would turn the 422 into a 500. This replaces
    # the handler for every route of the app, including ones added later.
    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, exc: RequestValidationError) -> JSONResponse:
        errors = [{key: error[key] for key in ("type", "loc", "msg")} for error in exc.errors()]
        return JSONResponse({"detail": errors}, status_code=422)

    return app


def _require_queue_name(queue: str) -> None:
    """Raise the 422 for a queue name in the path that Postgres cannot store (a NUL, say)."""
    try:
        require_storable_text(queue, "queue")
    except ValueError as exc:
        raise _refusal(exc, "path", "queue") from None


def _refusal(exc: ValueError, *loc: str) -> RequestValidationError:
    """The same 422 as for a body the model refuses."""
    return RequestValidationError([{"type": "value_error", "loc": loc, "msg": str(exc)}])


def _require_storable_queue_filter(queue: str | None) -> None:
    """Refuse (422) a `?queue=` that Postgres cannot compare with: a NUL would reach it."""
    if queue is not None:
        try:
            require_storable_text(queue, "queue")
        except ValueError as exc:
            raise _refusal(exc, "query", "queue") from None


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
            require_storable_text(value, "payload strings")
        elif isinstance(value, float) and not math.isfinite(value):
            raise ValueError("payload numbers must be finite")
        elif isinstance(value, dict | list):
            if depth > MAX_PAYLOAD_DEPTH:
                raise ValueError(f"payload must not nest more than {MAX_PAYLOAD_DEPTH} deep")
            children = [*value.keys(), *value.values()] if isinstance(value, dict) else value
            pending.extend((child, depth + 1) for child in children)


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
