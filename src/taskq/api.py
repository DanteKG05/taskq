"""Admin HTTP API: `create_app(backend)` returns a FastAPI app (DECISIONS.md D022).

    GET /healthz        200 {"status": "ok"}: the process is serving requests
    GET /jobs/{job_id}  the job as `job_to_dict`; 404 if there is no such job,
                        422 if `job_id` is not a UUID

Needs the optional `api` extra (from a checkout, `pip install -e ".[api]"`).
`taskq` itself does not import this module, so the core library works without
FastAPI.

There is no authentication: anyone who can reach the app can read any job,
payload included. Serve it only on a trusted network, or behind something that
authenticates.
"""

from __future__ import annotations

import uuid

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse

from taskq.backend import Backend
from taskq.job import job_to_dict


def create_app(backend: Backend) -> FastAPI:
    """Return an app that serves the jobs in `backend`.

    Serve it with any ASGI server. The backend is shared by concurrent
    requests, so it must be thread-safe, as `PostgresBackend` and
    `InMemoryBackend` are.
    """
    # The interactive docs pages are off: they load their scripts from a public
    # CDN into the admin's browser. The schema stays at /openapi.json.
    app = FastAPI(title="taskq admin", docs_url=None, redoc_url=None)

    # `async def`, so it answers on the event loop even when every worker thread
    # is stuck waiting for the database. It deliberately does not ask the backend.
    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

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
