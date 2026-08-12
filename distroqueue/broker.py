"""Every Redis operation in DistroQueue lives here. Nothing else in the
codebase should import `redis` directly — `worker.py` knows about
`broker.claim()`, not about Redis lists. That boundary is what makes the
coordination logic legible in one file instead of smeared across the
codebase, and lets it be unit-tested against a real local Redis without
spinning up a worker process or the API.

Key layout (see ENGINEER_NOTES.md for the reasoning):
  job:{id}                    -> JSON-serialized Job (string)
  queue:{queue}:ready         -> list of job ids, ready to be claimed
  worker:{worker_id}:processing -> list of job ids currently claimed by
                                    this worker (the "reliable queue" pattern:
                                    a job only leaves this list once it's
                                    been ack'd, so a dead worker's in-flight
                                    jobs are still discoverable)

Job records are stored as a single JSON string (`SET`/`GET`) rather than a
Redis Hash. A Hash would need `args`/`kwargs`/`result` flattened into scalar
fields since they're arbitrary nested JSON; storing the whole record as one
JSON blob avoids that flattening layer entirely. The tradeoff is losing
field-level atomic ops (e.g. `HINCRBY` on `attempts`) — but that atomicity
isn't needed here: only whichever worker currently holds a job's `LMOVE`
claim ever mutates its record, so there's never more than one writer.
"""

from __future__ import annotations

from typing import Any

from redis import Redis

from distroqueue.models import Job, JobState


def _job_key(job_id: str) -> str:
    return f"job:{job_id}"


def _ready_key(queue: str) -> str:
    return f"queue:{queue}:ready"


def _processing_key(worker_id: str) -> str:
    return f"worker:{worker_id}:processing"


def get_redis(redis_url: str, socket_timeout: float | None = None) -> Redis:
    """`socket_timeout` is the client's own read-timeout on the TCP socket —
    NOT the same thing as the `timeout` argument to a blocking command like
    BLMOVE. If the socket timeout is shorter than (or close to) a blocking
    command's wait, the client raises its own TimeoutError the moment the
    socket read outlasts it, even though Redis is behaving perfectly and
    would have returned nil right on schedule. Callers that issue blocking
    commands (the worker) must pass a socket_timeout comfortably larger than
    any blocking `timeout` they'll use; callers that never block (the API)
    can leave it at None.
    """
    return Redis.from_url(redis_url, decode_responses=True, socket_timeout=socket_timeout)


def save_job(r: Redis, job: Job) -> None:
    r.set(_job_key(job.id), job.model_dump_json())


def load_job(r: Redis, job_id: str) -> Job | None:
    raw = r.get(_job_key(job_id))
    if raw is None:
        return None
    return Job.model_validate_json(raw)


def enqueue(r: Redis, job: Job) -> Job:
    """Persist a new job record and make it visible to workers."""
    save_job(r, job)
    r.lpush(_ready_key(job.queue), job.id)
    return job


def claim(r: Redis, queue: str, worker_id: str, timeout: int) -> Job | None:
    """Block up to `timeout` seconds for a job on `queue`, atomically
    moving it from the ready list into this worker's processing list.

    The atomicity of BLMOVE is the whole safety property here: two workers
    calling claim() concurrently can never receive the same job id, because
    the pop-and-push happens as one indivisible Redis command. Returns None
    on timeout (no job became available) rather than raising, since that's
    an expected, routine outcome of polling an empty queue.
    """
    job_id = r.blmove(
        _ready_key(queue), _processing_key(worker_id), timeout, src="RIGHT", dest="LEFT"
    )
    if job_id is None:
        return None

    job = load_job(r, job_id)
    if job is None:
        # Defensive only: the id was in the queue but its record is gone
        # (e.g. manually deleted). Drop it from our processing list so it
        # doesn't sit there forever looking like an orphaned job.
        r.lrem(_processing_key(worker_id), 0, job_id)
        return None

    job.state = JobState.RUNNING
    job.worker_id = worker_id
    job.attempts += 1
    job.touch()
    save_job(r, job)
    return job


def ack_success(r: Redis, job: Job, result: Any) -> None:
    job.state = JobState.SUCCEEDED
    job.result = result
    job.touch()
    save_job(r, job)
    r.lrem(_processing_key(job.worker_id), 0, job.id)


def ack_failure(r: Redis, job: Job, error: str) -> None:
    """Phase 1 behaviour: one attempt, then FAILED for good. Phase 2 swaps
    this out for retry-with-backoff, re-queuing into a delayed set instead
    of terminating here.
    """
    job.state = JobState.FAILED
    job.last_error = error
    job.touch()
    save_job(r, job)
    r.lrem(_processing_key(job.worker_id), 0, job.id)


def queue_depth(r: Redis, queue: str) -> int:
    return r.llen(_ready_key(queue))
