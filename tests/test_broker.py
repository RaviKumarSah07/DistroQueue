from __future__ import annotations

import random
import threading
import time

from distroqueue import broker, config
from distroqueue.models import Job, JobState


def test_enqueue_and_claim_roundtrip(r):
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)

    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)

    assert claimed is not None
    assert claimed.id == job.id
    assert claimed.state == JobState.RUNNING
    assert claimed.attempts == 1
    assert claimed.worker_id == "worker-1"


def test_claim_on_empty_queue_times_out(r):
    assert broker.claim(r, "default", "worker-1", timeout=1) is None


def test_no_double_claim_across_workers(r):
    """The core mutual-exclusion property: once one worker claims a job,
    no other worker can claim the same job id.
    """
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)

    first = broker.claim(r, job.queue, "worker-1", timeout=1)
    second = broker.claim(r, job.queue, "worker-2", timeout=1)

    assert first is not None
    assert second is None


def test_ack_success_updates_state_and_clears_processing(r):
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)
    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)

    broker.ack_success(r, claimed, result=3)

    stored = broker.load_job(r, job.id)
    assert stored.state == JobState.SUCCEEDED
    assert stored.result == 3
    assert r.llen("worker:worker-1:processing") == 0


def test_ack_failure_with_attempts_remaining_schedules_retry(r):
    job = Job(task_name="add", args=[1, 2], max_attempts=3)
    broker.enqueue(r, job)
    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)  # attempts -> 1

    broker.ack_failure(r, claimed, "boom")

    stored = broker.load_job(r, job.id)
    assert stored.state == JobState.FAILED
    assert stored.last_error == "boom"
    assert stored.available_at > time.time()  # scheduled in the future
    assert r.llen("worker:worker-1:processing") == 0
    # not claimable yet: it's parked in the delayed set, not the ready list
    assert r.zscore(f"queue:{job.queue}:delayed", job.id) == stored.available_at
    assert broker.queue_depth(r, job.queue) == 0
    assert broker.dlq_depth(r, job.queue) == 0


def test_ack_failure_exhausting_attempts_goes_to_dlq(r):
    job = Job(task_name="add", args=[1, 2], max_attempts=1)
    broker.enqueue(r, job)
    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)  # attempts -> 1 == max

    broker.ack_failure(r, claimed, "fatal")

    stored = broker.load_job(r, job.id)
    assert stored.state == JobState.DEAD
    assert stored.last_error == "fatal"
    assert broker.dlq_depth(r, job.queue) == 1
    assert broker.delayed_depth(r, job.queue) == 0
    assert r.llen("worker:worker-1:processing") == 0


def test_promote_due_jobs_moves_elapsed_retries_to_ready(r):
    job = Job(task_name="add", args=[1, 2], max_attempts=3)
    broker.enqueue(r, job)
    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)
    broker.ack_failure(r, claimed, "boom")
    assert broker.queue_depth(r, job.queue) == 0

    # Backdate the schedule so it reads as already due, instead of sleeping
    # in a test for real wall-clock time to pass.
    r.zadd(f"queue:{job.queue}:delayed", {job.id: time.time() - 1})

    moved = broker.promote_due_jobs(r, job.queue, limit=10)

    assert moved == [job.id]
    assert broker.delayed_depth(r, job.queue) == 0
    assert broker.queue_depth(r, job.queue) == 1

    # and it's claimable again, same as any ready job
    reclaimed = broker.claim(r, job.queue, "worker-2", timeout=1)
    assert reclaimed is not None
    assert reclaimed.id == job.id
    assert reclaimed.attempts == 2


def test_promote_due_jobs_leaves_not_yet_due_jobs_alone(r):
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)
    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)
    broker.ack_failure(r, claimed, "boom")  # scheduled well into the future

    moved = broker.promote_due_jobs(r, job.queue, limit=10)

    assert moved == []
    assert broker.delayed_depth(r, job.queue) == 1
    assert broker.queue_depth(r, job.queue) == 0


def test_compute_backoff_delay_grows_with_attempts_and_stays_bounded(r):
    random.seed(0)
    small = max(broker.compute_backoff_delay(1) for _ in range(200))
    large = max(broker.compute_backoff_delay(6) for _ in range(200))

    assert 0 <= small <= config.RETRY_BASE_DELAY_SECONDS
    assert small < large <= config.RETRY_MAX_DELAY_SECONDS


def test_submit_without_idempotency_key_always_creates_a_new_job(r):
    job_a = broker.submit(r, Job(task_name="add", args=[1, 1]))
    job_b = broker.submit(r, Job(task_name="add", args=[1, 1]))

    assert job_a.id != job_b.id
    assert broker.queue_depth(r, "default") == 2


def test_submit_with_same_idempotency_key_dedupes(r):
    first = broker.submit(r, Job(task_name="add", args=[1, 1], idempotency_key="req-1"))
    second = broker.submit(r, Job(task_name="add", args=[1, 1], idempotency_key="req-1"))

    assert first.id == second.id
    # only one job ever made it onto the ready list
    assert broker.queue_depth(r, "default") == 1


def test_submit_with_different_idempotency_keys_does_not_dedupe(r):
    first = broker.submit(r, Job(task_name="add", args=[1, 1], idempotency_key="req-1"))
    second = broker.submit(r, Job(task_name="add", args=[1, 1], idempotency_key="req-2"))

    assert first.id != second.id
    assert broker.queue_depth(r, "default") == 2


def test_concurrent_claims_have_no_overlap(r):
    """Fire up several real threads hammering claim() against the same
    Redis instance concurrently. This is what 'two workers never process
    the same job twice' actually means as a testable property — not a
    glance at logs, but every job id claimed by exactly one worker.
    """
    n_jobs = 50
    n_workers = 8

    for i in range(n_jobs):
        broker.enqueue(r, Job(task_name="add", args=[i, i]))

    claimed_ids: list[str] = []
    lock = threading.Lock()

    def worker_loop(worker_id: str) -> None:
        while True:
            job = broker.claim(r, "default", worker_id, timeout=1)
            if job is None:
                return
            with lock:
                claimed_ids.append(job.id)

    threads = [
        threading.Thread(target=worker_loop, args=(f"w{i}",)) for i in range(n_workers)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)

    assert len(claimed_ids) == n_jobs
    assert len(set(claimed_ids)) == n_jobs  # no id claimed twice
