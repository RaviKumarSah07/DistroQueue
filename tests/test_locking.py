from __future__ import annotations

import time

from distroqueue import broker
from distroqueue.models import Job, JobState


def test_claim_sets_a_lock_with_a_fresh_token(r):
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)

    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)

    assert claimed.lock_token is not None
    assert r.get(f"lock:job:{claimed.id}") == claimed.lock_token


def test_ack_success_with_valid_token_is_accepted(r):
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)
    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)

    accepted = broker.ack_success(r, claimed, result=3)

    assert accepted is True
    assert broker.load_job(r, job.id).state == JobState.SUCCEEDED


def test_stale_ack_success_is_rejected_and_does_not_corrupt_the_record(r):
    """The core scenario from ENGINEER_NOTES.md: worker A claims a job,
    stalls long enough that someone else takes over, then wakes up and
    tries to report an outcome using its now-stale token. That report must
    be rejected without touching whatever the real current owner wrote.
    """
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)
    stale_claim = broker.claim(r, job.queue, "worker-A", timeout=1)

    # Simulate worker B taking over: its own claim() would overwrite the
    # lock with a new token and a new job snapshot. Do that directly here.
    r.set(f"lock:job:{job.id}", "worker-B-token", px=15000)
    current_record = broker.load_job(r, job.id)
    current_record.state = JobState.RUNNING
    current_record.worker_id = "worker-B"
    current_record.lock_token = "worker-B-token"
    broker.save_job(r, current_record)

    # Worker A, unaware any of that happened, finally finishes and acks
    # using the token it was originally handed.
    accepted = broker.ack_success(r, stale_claim, result="stale-result-from-A")

    assert accepted is False
    still_owned_by_b = broker.load_job(r, job.id)
    assert still_owned_by_b.worker_id == "worker-B"
    assert still_owned_by_b.state == JobState.RUNNING
    assert still_owned_by_b.result is None  # A's stale result never landed


def test_stale_ack_failure_is_also_rejected(r):
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)
    stale_claim = broker.claim(r, job.queue, "worker-A", timeout=1)

    r.set(f"lock:job:{job.id}", "worker-B-token", px=15000)

    accepted = broker.ack_failure(r, stale_claim, "A's stale failure report")

    assert accepted is False
    # A's failure must not have scheduled a bogus retry or DLQ entry
    assert broker.delayed_depth(r, job.queue) == 0
    assert broker.dlq_depth(r, job.queue) == 0


def test_renew_lock_succeeds_with_matching_token_and_fails_otherwise(r):
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)
    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)

    assert broker.renew_lock(r, claimed.id, claimed.lock_token, ttl_seconds=30) is True
    assert broker.renew_lock(r, claimed.id, "wrong-token", ttl_seconds=30) is False


def test_reap_orphaned_jobs_only_touches_jobs_with_a_lapsed_lock(r):
    healthy = Job(task_name="add", args=[1, 1])
    orphaned = Job(task_name="add", args=[2, 2])
    broker.enqueue(r, healthy)
    broker.enqueue(r, orphaned)

    claimed_healthy = broker.claim(r, healthy.queue, "worker-alive", timeout=1)
    claimed_orphaned = broker.claim(r, orphaned.queue, "worker-dead", timeout=1)

    # Simulate only the second worker's lock lapsing (e.g. it crashed and
    # stopped renewing) by deleting just that lock, rather than sleeping
    # for a real TTL to expire.
    r.delete(f"lock:job:{claimed_orphaned.id}")

    reaped = broker.reap_orphaned_jobs(r)

    assert reaped == [claimed_orphaned.id]
    # the healthy job's claim is untouched
    assert broker.load_job(r, claimed_healthy.id).state == JobState.RUNNING
    assert r.lrange("worker:worker-alive:processing", 0, -1) == [claimed_healthy.id]
    # the orphaned job went through the normal failure path (retry-scheduled,
    # since max_attempts defaults to 3 and this was attempt 1)
    orphaned_record = broker.load_job(r, claimed_orphaned.id)
    assert orphaned_record.state == JobState.FAILED
    assert "orphaned" in orphaned_record.last_error
    assert broker.delayed_depth(r, orphaned.queue) == 1
    assert r.llen("worker:worker-dead:processing") == 0


def test_reap_orphaned_jobs_sends_exhausted_orphans_to_dlq(r):
    job = Job(task_name="add", args=[1, 1], max_attempts=1)
    broker.enqueue(r, job)
    claimed = broker.claim(r, job.queue, "worker-dead", timeout=1)  # attempts -> 1 == max
    r.delete(f"lock:job:{claimed.id}")

    reaped = broker.reap_orphaned_jobs(r)

    assert reaped == [claimed.id]
    assert broker.load_job(r, claimed.id).state == JobState.DEAD
    assert broker.dlq_depth(r, job.queue) == 1


def test_heartbeat_renew_and_query(r):
    assert broker.is_worker_alive(r, "worker-1") is False
    assert broker.active_worker_ids(r) == []

    broker.renew_heartbeat(r, "worker-1", ttl_seconds=30)

    assert broker.is_worker_alive(r, "worker-1") is True
    assert broker.active_worker_ids(r) == ["worker-1"]


def test_heartbeat_expires_after_its_real_ttl(r):
    """The one place a short real sleep is worth it: proving the TTL is
    actually wired to Redis's own expiry, not just to our own bookkeeping.
    """
    broker.renew_heartbeat(r, "worker-1", ttl_seconds=0.05)
    assert broker.is_worker_alive(r, "worker-1") is True

    time.sleep(0.15)

    assert broker.is_worker_alive(r, "worker-1") is False
