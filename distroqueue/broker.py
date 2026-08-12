"""Every Redis operation in DistroQueue lives here. Nothing else in the
codebase should import `redis` directly — `worker.py` knows about
`broker.claim()`, not about Redis lists. That boundary is what makes the
coordination logic legible in one file instead of smeared across the
codebase, and lets it be unit-tested against a real local Redis without
spinning up a worker process or the API.

Key layout (see ENGINEER_NOTES.md for the reasoning):
  job:{id}                      -> JSON-serialized Job (string)
  queue:{queue}:ready           -> list of job ids, ready to be claimed
  queue:{queue}:delayed         -> zset of job ids scored by available_at,
                                    waiting out a retry backoff
  queue:{queue}:dlq             -> list of job ids that exhausted max_attempts
  worker:{worker_id}:processing -> list of job ids currently claimed by this
                                    worker (the "reliable queue" pattern: a
                                    job only leaves this list once it's been
                                    ack'd, so a dead worker's in-flight jobs
                                    are still discoverable)
  idempotency:{key}             -> job id that first claimed this key (TTL'd)

Job records are stored as a single JSON string (`SET`/`GET`) rather than a
Redis Hash. A Hash would need `args`/`kwargs`/`result` flattened into scalar
fields since they're arbitrary nested JSON; storing the whole record as one
JSON blob avoids that flattening layer entirely. The tradeoff is losing
field-level atomic ops (e.g. `HINCRBY` on `attempts`) — but that atomicity
isn't needed here: only whichever worker currently holds a job's claim ever
mutates its record, so there's never more than one writer. The scheduler
(see `promote_due_jobs`) is deliberately written to preserve that invariant
too — it only ever moves opaque job ids between queue structures and never
touches a job's JSON record.
"""

from __future__ import annotations

import random
import logging
import time
from typing import Any

from redis import Redis

from distroqueue import config
from distroqueue.models import Job, JobState

log = logging.getLogger("distroqueue.broker")

# KEYS[1] = delayed zset, KEYS[2] = ready list
# ARGV[1] = now (score cutoff), ARGV[2] = max jobs to move this tick
#
# Runs as one atomic unit server-side, so two scheduler ticks (or two
# scheduler processes) racing each other can never both move the same job:
# whichever one's ZREM lands first is the only one that finds it. See
# ENGINEER_NOTES.md for why this needs to be a script instead of three
# separate ZRANGEBYSCORE/ZREM/LPUSH round trips.
_PROMOTE_DUE_SCRIPT = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
for _, job_id in ipairs(due) do
    redis.call('ZREM', KEYS[1], job_id)
    redis.call('LPUSH', KEYS[2], job_id)
end
return due
"""


def _job_key(job_id: str) -> str:
    return f"job:{job_id}"


def _ready_key(queue: str) -> str:
    return f"queue:{queue}:ready"


def _delayed_key(queue: str) -> str:
    return f"queue:{queue}:delayed"


def _dlq_key(queue: str) -> str:
    return f"queue:{queue}:dlq"


def _processing_key(worker_id: str) -> str:
    return f"worker:{worker_id}:processing"


def _idempotency_key(key: str) -> str:
    return f"idempotency:{key}"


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
    """Persist a new job record and make it visible to workers immediately.
    Low-level primitive — assumes any idempotency check has already
    happened. Most callers want `submit()` instead.
    """
    save_job(r, job)
    r.lpush(_ready_key(job.queue), job.id)
    return job


def submit(r: Redis, job: Job) -> Job:
    """Idempotency-aware entry point for brand-new job submissions (this is
    what the API calls). If `job.idempotency_key` is set, atomically claims
    that key for this job's id via SET NX — the only way another concurrent
    submission carrying the same key could "win" the race, since a plain
    GET-then-SET would leave a window where both requests see no existing
    key and both proceed. If the key was already claimed by an earlier
    submission, returns *that* job instead of creating a new one.
    """
    if job.idempotency_key:
        idem_key = _idempotency_key(job.idempotency_key)
        won = r.set(idem_key, job.id, nx=True, ex=config.IDEMPOTENCY_TTL_SECONDS)
        if not won:
            existing_id = r.get(idem_key)
            existing = load_job(r, existing_id) if existing_id else None
            if existing is not None:
                return existing
            # existing_id pointed at a job record that's gone (shouldn't
            # happen — job records have no TTL — but don't crash over it).
            r.set(idem_key, job.id, ex=config.IDEMPOTENCY_TTL_SECONDS)

    return enqueue(r, job)


def claim(r: Redis, queue: str, worker_id: str, timeout: int) -> Job | None:
    """Block up to `timeout` seconds for a job on `queue`, atomically
    moving it from the ready list into this worker's processing list.

    The atomicity of BLMOVE is the whole safety property here: two workers
    calling claim() concurrently can never receive the same job id, because
    the pop-and-push happens as one indivisible Redis command. Returns None
    on timeout (no job became available) rather than raising, since that's
    an expected, routine outcome of polling an empty queue. Works
    unchanged for a job re-entering the ready list after a retry backoff —
    state is set to RUNNING unconditionally, regardless of whether it was
    PENDING (fresh) or FAILED (retrying) beforehand.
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


def compute_backoff_delay(attempts: int) -> float:
    """Full-jitter exponential backoff (AWS's "Exponential Backoff and
    Jitter" formulation): delay = random(0, min(max_delay, base * 2^(n-1))).
    Spreads out synchronized retries across the *entire* window instead of
    just the top half (as "equal jitter" would), which is what actually
    matters when a batch of jobs fails together and you don't want them all
    hammering the same downstream dependency again at the same instant.
    See ENGINEER_NOTES.md for the full comparison.
    """
    cap = min(config.RETRY_MAX_DELAY_SECONDS, config.RETRY_BASE_DELAY_SECONDS * (2 ** (attempts - 1)))
    return random.uniform(0, cap)


def ack_failure(r: Redis, job: Job, error: str) -> None:
    """An attempt just failed. If attempts remain, schedule a retry with
    full-jitter exponential backoff (state -> FAILED, parked in the delayed
    zset until `available_at`). If attempts are exhausted, the job is
    permanently dead (state -> DEAD, moved to the DLQ instead of vanishing).

    Either way the job leaves this worker's processing list — from the
    reaper's perspective (Phase 3), this attempt is over.
    """
    job.last_error = error
    job.touch()

    if job.attempts >= job.max_attempts:
        job.state = JobState.DEAD
        save_job(r, job)
        r.lpush(_dlq_key(job.queue), job.id)
        log.warning(
            "job=%s exhausted %d/%d attempts, moved to DLQ: %s",
            job.id, job.attempts, job.max_attempts, error,
        )
    else:
        delay = compute_backoff_delay(job.attempts)
        job.state = JobState.FAILED
        job.available_at = time.time() + delay
        save_job(r, job)
        r.zadd(_delayed_key(job.queue), {job.id: job.available_at})
        log.info(
            "job=%s attempt %d/%d failed, retrying in %.2fs: %s",
            job.id, job.attempts, job.max_attempts, delay, error,
        )

    r.lrem(_processing_key(job.worker_id), 0, job.id)


def promote_due_jobs(r: Redis, queue: str, limit: int = config.SCHEDULER_BATCH_SIZE) -> list[str]:
    """Move jobs whose retry backoff has elapsed from the delayed zset to
    the ready list, atomically (see _PROMOTE_DUE_SCRIPT). Returns the ids
    moved, purely so a caller (the scheduler loop) can log something
    meaningful. Deliberately does not touch job JSON records — see the
    module docstring and ENGINEER_NOTES.md for why that matters.
    """
    script = r.register_script(_PROMOTE_DUE_SCRIPT)
    moved = script(keys=[_delayed_key(queue), _ready_key(queue)], args=[time.time(), limit])
    return list(moved)


def queue_depth(r: Redis, queue: str) -> int:
    return r.llen(_ready_key(queue))


def delayed_depth(r: Redis, queue: str) -> int:
    return r.zcard(_delayed_key(queue))


def dlq_depth(r: Redis, queue: str) -> int:
    return r.llen(_dlq_key(queue))


def queue_stats(r: Redis, queue: str) -> dict[str, int]:
    return {
        "ready": queue_depth(r, queue),
        "delayed": delayed_depth(r, queue),
        "dlq": dlq_depth(r, queue),
    }
