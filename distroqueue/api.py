"""HTTP front door onto the broker. Deliberately thin: validate, assign an
id, persist, push onto the ready list, return immediately. A job queue's
whole point is decoupling "submitted" from "executed," so this API is
fire-and-forget by design — it never blocks waiting for a worker.

Route handlers are plain `def`, not `async def`. The broker is a synchronous
Redis client (matches the worker's simple blocking loop — see
ENGINEER_NOTES.md for why there's only one Redis client flavour in this
project, not a sync one for the worker and an async one for the API).
Starlette runs sync `def` path operations in a thread pool automatically,
which is exactly the right tool for wrapping a sync library in an async app.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

from distroqueue import broker, config
from distroqueue.models import Job

app = FastAPI(title="DistroQueue", description="A mini-Celery-style job scheduler.")
_redis = broker.get_redis(config.REDIS_URL)
_DASHBOARD_FILE = Path(__file__).resolve().parent.parent / "dashboard" / "index.html"


class SubmitJobRequest(BaseModel):
    task_name: str
    args: list[Any] = []
    kwargs: dict[str, Any] = {}
    queue: str = config.DEFAULT_QUEUE
    max_attempts: int = config.DEFAULT_MAX_ATTEMPTS
    idempotency_key: str | None = None


class SubmitJobResponse(BaseModel):
    id: str
    state: str


@app.get("/healthz")
def healthz() -> dict[str, str]:
    _redis.ping()
    return {"status": "ok"}


@app.post("/jobs", response_model=SubmitJobResponse, status_code=202)
def submit_job(payload: SubmitJobRequest) -> SubmitJobResponse:
    job = Job(
        task_name=payload.task_name,
        args=payload.args,
        kwargs=payload.kwargs,
        queue=payload.queue,
        max_attempts=payload.max_attempts,
        idempotency_key=payload.idempotency_key,
    )
    stored = broker.submit(_redis, job)
    return SubmitJobResponse(id=stored.id, state=stored.state.value)


@app.get("/jobs/{job_id}", response_model=Job)
def get_job(job_id: str) -> Job:
    job = broker.load_job(_redis, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job


@app.get("/stats")
def stats(queue: str = config.DEFAULT_QUEUE) -> dict[str, int]:
    return broker.queue_stats(_redis, queue)


@app.get("/workers")
def workers() -> list[str]:
    return broker.active_worker_ids(_redis)


@app.get("/dashboard")
def dashboard() -> FileResponse:
    # Served from this same app, not opened as a bare file, so its fetch()
    # calls to /stats and /workers are same-origin — no CORS to configure.
    return FileResponse(_DASHBOARD_FILE)
