from __future__ import annotations

import threading

from distroqueue import broker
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


def test_ack_failure_updates_state_and_clears_processing(r):
    job = Job(task_name="add", args=[1, 2])
    broker.enqueue(r, job)
    claimed = broker.claim(r, job.queue, "worker-1", timeout=1)

    broker.ack_failure(r, claimed, "boom")

    stored = broker.load_job(r, job.id)
    assert stored.state == JobState.FAILED
    assert stored.last_error == "boom"
    assert r.llen("worker:worker-1:processing") == 0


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
