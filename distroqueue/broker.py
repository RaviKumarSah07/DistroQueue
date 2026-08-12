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
  worker:{worker_id}:heartbeat  -> liveness marker (TTL'd), renewed while the
                                    worker process is alive - independent of
                                    whether it currently holds any job
  lock:job:{id}                 -> fencing token (TTL'd) for whoever currently
                                    owns execution of this specific job
  idempotency:{key}             -> job id that first claimed this key (TTL'd)

Job records are stored as a single JSON string (`SET`/`GET`) rather than a
Redis Hash. A Hash would need `args`/`kwargs`/`result` flattened into scalar
fields since they're arbitrary nested JSON; storing the whole record as one
JSON blob avoids that flattening layer entirely. The tradeoff is losing
field-level atomic ops (e.g. `HINCRBY` on `attempts`) — but that atomicity
isn't needed here: only whichever worker currently holds a job's claim ever
mutates its record, so there's never more than one legitimate writer at a
time. "Legitimate" is doing real work in that sentence as of Phase 3: a
worker that's stalled long enough for its lock to lapse is no longer
legitimate even though it might still try to write, which is exactly what
the fenced commit below exists to catch. The scheduler (`promote_due_jobs`)
preserves the single-writer invariant a different way — it only ever moves
opaque job ids between queue structures and never touches a job's JSON
record at all.
"""

from __future__ import annotations

import logging
import random
import time
import uuid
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

# KEYS[1] = lock key, KEYS[2] = job record key, KEYS[3] = claiming worker's processing list
# ARGV[1] = my fencing token, ARGV[2] = new job JSON, ARGV[3] = job id
#
# The only way a worker's ack gets committed: its token must still be the
# one sitting at the lock key, checked and written as one atomic step so
# there's no gap between "check" and "write" for another client to land in.
# A plain GET-then-SET would leave exactly that gap. See ENGINEER_NOTES.md
# for the stalled-worker scenario this closes.
_FENCED_COMMIT_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if current == false or current ~= ARGV[1] then
    return 0
end
redis.call('SET', KEYS[2], ARGV[2])
redis.call('LREM', KEYS[3], 0, ARGV[3])
return 1
"""

# KEYS[1] = lock key, ARGV[1] = my fencing token, ARGV[2] = new TTL in ms
#
# Same shape, different purpose: only extend the lock if it's still mine.
# Without the token check, a "SET ... XX" (extend if it exists) could
# resurrect a claim that's since been legitimately handed to someone else.
_RENEW_LOCK_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    redis.call('PEXPIRE', KEYS[1], ARGV[2])
    return 1
end
return 0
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


def _heartbeat_key(worker_id: str) -> str:
    return f"worker:{worker_id}:heartbeat"


def _lock_key(job_id: str) -> str:
    return f"lock:job:{job_id}"


def _idempotency_key(key: str) -> str:
    return f"idempotency:{key}"


def _stats_key(name: str) -> str:
    return f"stats:{name}"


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
    moving it from the ready list into this worker's processing list, and
    acquire a fresh fencing-token lock for this specific claim episode.

    The atomicity of BLMOVE is what prevents two workers from ever claiming
    the same job id in the first place — that guarantee doesn't need a
    lock. The lock set here exists for what happens *after* a successful
    claim: it lets a later ack (or the reaper) tell whether this worker is
    still the legitimate owner of the job by the time it's done, which
    BLMOVE alone has no way to express. See ENGINEER_NOTES.md.

    Returns None on timeout (no job became available) rather than raising,
    since that's an expected, routine outcome of polling an empty queue.
    Works unchanged for a job re-entering the ready list after a retry
    backoff or an orphan-recovery requeue — state is set to RUNNING
    unconditionally, regardless of what it was before.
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

    token = uuid.uuid4().hex
    r.set(_lock_key(job_id), token, px=int(config.LOCK_TTL_SECONDS * 1000))

    job.state = JobState.RUNNING
    job.worker_id = worker_id
    job.attempts += 1
    job.lock_token = token
    job.touch()
    save_job(r, job)
    return job


def _fenced_commit(r: Redis, job: Job) -> bool:
    """Write `job`'s current in-memory state to Redis, but only if the
    worker recorded on it (`job.worker_id`) still holds a matching lock
    token. Returns whether the write was accepted.
    """
    script = r.register_script(_FENCED_COMMIT_SCRIPT)
    result = script(
        keys=[_lock_key(job.id), _job_key(job.id), _processing_key(job.worker_id)],
        args=[job.lock_token or "", job.model_dump_json(), job.id],
    )
    return bool(result)


def ack_success(r: Redis, job: Job, result: Any) -> bool:
    """Report that a claimed job succeeded. Fenced: if this worker's lock
    on the job has since lapsed and been reassigned, the write is rejected
    (a no-op) instead of overwriting whatever the new owner has recorded.
    Returns whether the ack was accepted.
    """
    job.state = JobState.SUCCEEDED
    job.result = result
    job.touch()
    ok = _fenced_commit(r, job)
    if not ok:
        log.warning(
            "job=%s stale ack_success from worker=%s rejected — lock no longer "
            "held, job was already reassigned",
            job.id, job.worker_id,
        )
    else:
        r.incr(_stats_key("succeeded"))
    return ok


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


def _resolve_failure_outcome(job: Job, error: str) -> tuple[Job, bool]:
    """Decide what a failed attempt means for `job`: another retry, or
    exhausted. Pure decision logic shared by the fenced worker-ack path
    (`ack_failure`) and the unfenced reaper path (`reap_orphaned_jobs`) —
    what differs between those two callers is *whether the write that
    follows needs to check a lock token*, not how the outcome is decided.
    Returns (job, moved_to_dlq).
    """
    job.last_error = error
    job.touch()
    if job.attempts >= job.max_attempts:
        job.state = JobState.DEAD
        return job, True
    delay = compute_backoff_delay(job.attempts)
    job.state = JobState.FAILED
    job.available_at = time.time() + delay
    return job, False


def ack_failure(r: Redis, job: Job, error: str) -> bool:
    """Report that a claimed job's attempt failed. Fenced, same as
    ack_success — a stale worker's failure report can't clobber a job
    that's already been reassigned and possibly completed by someone else.

    If attempts remain, schedules a retry with full-jitter exponential
    backoff. If attempts are exhausted, the job moves to the DLQ instead of
    vanishing. Returns whether the ack was accepted.
    """
    outcome_job, dead = _resolve_failure_outcome(job, error)
    ok = _fenced_commit(r, outcome_job)
    if not ok:
        log.warning(
            "job=%s stale ack_failure from worker=%s rejected — lock no longer "
            "held, job was already reassigned",
            job.id, job.worker_id,
        )
        return False

    if dead:
        r.lpush(_dlq_key(outcome_job.queue), outcome_job.id)
        r.incr(_stats_key("dead"))
        log.warning(
            "job=%s exhausted %d/%d attempts, moved to DLQ: %s",
            outcome_job.id, outcome_job.attempts, outcome_job.max_attempts, error,
        )
    else:
        r.zadd(_delayed_key(outcome_job.queue), {outcome_job.id: outcome_job.available_at})
        r.incr(_stats_key("retried"))
        log.info(
            "job=%s attempt %d/%d failed, retrying in %.2fs: %s",
            outcome_job.id, outcome_job.attempts, outcome_job.max_attempts,
            outcome_job.available_at - time.time(), error,
        )
    return True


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


def renew_lock(r: Redis, job_id: str, token: str, ttl_seconds: float) -> bool:
    """Extend a job's lock, but only if `token` still matches what's
    stored — see _RENEW_LOCK_SCRIPT. Returns whether the renewal landed;
    False means this claim has already lapsed and been taken over.
    """
    script = r.register_script(_RENEW_LOCK_SCRIPT)
    result = script(keys=[_lock_key(job_id)], args=[token, int(ttl_seconds * 1000)])
    return bool(result)


def renew_heartbeat(r: Redis, worker_id: str, ttl_seconds: float) -> None:
    """Mark a worker as alive for another `ttl_seconds`. Independent of any
    job lock — a worker with nothing claimed still renews this.
    """
    r.set(_heartbeat_key(worker_id), time.time(), px=int(ttl_seconds * 1000))


def is_worker_alive(r: Redis, worker_id: str) -> bool:
    return bool(r.exists(_heartbeat_key(worker_id)))


def active_worker_ids(r: Redis) -> list[str]:
    """Worker ids with a currently-live heartbeat. Used for observability
    (Phase 4's dashboard) — NOT used by the reaper, which decides orphan
    status per-job from that job's own lock, not from worker liveness. See
    ENGINEER_NOTES.md for why those are kept as separate signals.
    """
    ids = []
    for key in r.scan_iter(match="worker:*:heartbeat"):
        ids.append(key.split(":", 2)[1])
    return ids


def reap_orphaned_jobs(r: Redis) -> list[str]:
    """Sweep every worker's processing list for jobs whose lock has
    lapsed, and requeue them (through the same backoff-or-DLQ decision a
    normal task failure goes through — an orphaned job still counts as a
    used attempt, so a job that reliably kills its worker eventually lands
    in the DLQ instead of taking down workers forever).

    Not scoped to a single queue, deliberately: processing lists are keyed
    per-worker (`worker:{id}:processing`), not per-queue, since a given
    worker process only ever consumes one queue at a time anyway. Each
    orphaned job gets requeued onto *its own* recorded queue
    (`outcome_job.queue`), so this stays correct regardless of how many
    queues are in play across the fleet of workers.

    Deliberately unfenced: by the time a job gets here, its lock is
    already gone, so there is no token left to check against — the
    reaper's authority comes from directly observing that absence, not
    from holding a lock itself. See ENGINEER_NOTES.md for the one race
    this doesn't close, and why.
    """
    reaped: list[str] = []
    for processing_key in r.scan_iter(match="worker:*:processing"):
        for job_id in r.lrange(processing_key, 0, -1):
            if r.exists(_lock_key(job_id)):
                continue  # still actively renewed — not orphaned

            job = load_job(r, job_id)
            r.lrem(processing_key, 0, job_id)
            if job is None or job.state != JobState.RUNNING:
                continue  # already resolved by someone else; just tidy up

            outcome_job, dead = _resolve_failure_outcome(
                job, f"worker '{job.worker_id}' went silent (lock lapsed) - job orphaned"
            )
            save_job(r, outcome_job)
            r.incr(_stats_key("orphaned"))
            if dead:
                r.lpush(_dlq_key(outcome_job.queue), outcome_job.id)
                r.incr(_stats_key("dead"))
                log.warning(
                    "job=%s orphaned by worker=%s, exhausted %d/%d attempts, moved to DLQ",
                    job_id, job.worker_id, outcome_job.attempts, outcome_job.max_attempts,
                )
            else:
                r.zadd(_delayed_key(outcome_job.queue), {outcome_job.id: outcome_job.available_at})
                r.incr(_stats_key("retried"))
                log.warning(
                    "job=%s orphaned by worker=%s (attempt %d/%d), rescheduled in %.2fs",
                    job_id, job.worker_id, outcome_job.attempts, outcome_job.max_attempts,
                    outcome_job.available_at - time.time(),
                )
            reaped.append(job_id)
    return reaped


def queue_depth(r: Redis, queue: str) -> int:
    return r.llen(_ready_key(queue))


def delayed_depth(r: Redis, queue: str) -> int:
    return r.zcard(_delayed_key(queue))


def dlq_depth(r: Redis, queue: str) -> int:
    return r.llen(_dlq_key(queue))


def outcome_counts(r: Redis) -> dict[str, int]:
    """Cumulative, all-time counters — not per-queue. Incremented at the
    exact points ack_success/ack_failure/reap_orphaned_jobs already decide
    an outcome, since nothing else in this system keeps a history of job
    ids to derive these from after the fact (see ENGINEER_NOTES.md: no
    global job index exists, on purpose).
    """
    keys = ("succeeded", "dead", "retried", "orphaned")
    values = r.mget([_stats_key(k) for k in keys])
    return {k: int(v) if v is not None else 0 for k, v in zip(keys, values)}


def queue_stats(r: Redis, queue: str) -> dict[str, int]:
    stats = {
        "ready": queue_depth(r, queue),
        "delayed": delayed_depth(r, queue),
        "dlq": dlq_depth(r, queue),
    }
    stats.update(outcome_counts(r))
    return stats
