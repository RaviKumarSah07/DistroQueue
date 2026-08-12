"""Worker process entrypoint: `python -m distroqueue.worker`.

Deliberately a standalone process, not something spawned via Python's
`multiprocessing` — see ENGINEER_NOTES.md. Run as many of these as you want,
in as many terminals (or machines) as you want, all pointed at the same
Redis; that's the whole "distributed" in DistroQueue.

Single-threaded *task execution* loop: claim one job, run it, ack it,
repeat. All the interesting concurrency in this system is *across* worker
processes, coordinated through Redis — not inside one. The one exception is
a small background thread (see `_heartbeat_loop`) that does nothing but
renew this worker's liveness key and its current job's lock — it never runs
task code and does no work while idle, so it's closer to a TCP keepalive
than to "the worker does two jobs at once."
"""

from __future__ import annotations

import argparse
import importlib
import logging
import os
import socket
import threading
import uuid

from distroqueue import broker, config
from distroqueue.registry import get_task

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s"
)
log = logging.getLogger("distroqueue.worker")


def make_worker_id() -> str:
    return f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


class _CurrentJob:
    """Thread-safe handoff of "what job (if any) am I working on right
    now" from the main loop to the heartbeat thread. A single (job_id,
    lock_token) pair is all the heartbeat thread needs to know what to
    renew; a plain lock-guarded holder is all that warrants for that.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._job_id: str | None = None
        self._lock_token: str | None = None

    def set(self, job_id: str, lock_token: str) -> None:
        with self._lock:
            self._job_id = job_id
            self._lock_token = lock_token

    def clear(self) -> None:
        with self._lock:
            self._job_id = None
            self._lock_token = None

    def snapshot(self) -> tuple[str | None, str | None]:
        with self._lock:
            return self._job_id, self._lock_token


def _heartbeat_loop(
    redis_url: str, worker_id: str, current: _CurrentJob, stop_event: threading.Event
) -> None:
    # Its own connection, deliberately — see ENGINEER_NOTES.md: this avoids
    # having to reason about whether the main loop's blocking BLMOVE could
    # ever interact badly with a concurrent call on a shared connection.
    hb_redis = broker.get_redis(redis_url)
    while not stop_event.is_set():
        broker.renew_heartbeat(hb_redis, worker_id, config.HEARTBEAT_TTL_SECONDS)

        job_id, token = current.snapshot()
        if job_id is not None:
            renewed = broker.renew_lock(hb_redis, job_id, token, config.LOCK_TTL_SECONDS)
            if not renewed:
                log.warning(
                    "lock for job=%s is no longer ours — it was reassigned while "
                    "we were still working on it; our eventual ack will be rejected",
                    job_id,
                )

        stop_event.wait(config.HEARTBEAT_INTERVAL_SECONDS)


def run(worker_id: str, queue: str, tasks_module: str, redis_url: str) -> None:
    # Task modules register themselves via the @task decorator as a side
    # effect of being imported — the worker has to import them before it can
    # look anything up by name. This mirrors Celery's `-A`/`--include`.
    importlib.import_module(tasks_module)

    # Socket timeout must comfortably exceed the BLMOVE poll timeout — see
    # the docstring on broker.get_redis for why.
    r = broker.get_redis(redis_url, socket_timeout=config.WORKER_POLL_TIMEOUT_SECONDS + 10)

    current = _CurrentJob()
    stop_event = threading.Event()
    hb_thread = threading.Thread(
        target=_heartbeat_loop, args=(redis_url, worker_id, current, stop_event), daemon=True
    )
    hb_thread.start()

    log.info(
        "worker %s starting | pid=%d | queue=%s | tasks_module=%s",
        worker_id, os.getpid(), queue, tasks_module,
    )

    while True:
        job = broker.claim(r, queue, worker_id, timeout=config.WORKER_POLL_TIMEOUT_SECONDS)
        if job is None:
            continue  # poll timed out, nothing waiting — loop and block again

        current.set(job.id, job.lock_token)
        log.info(
            "claimed job=%s task=%s attempt=%d/%d",
            job.id,
            job.task_name,
            job.attempts,
            job.max_attempts,
        )
        try:
            fn = get_task(job.task_name)
            result = fn(*job.args, **job.kwargs)
        except Exception as exc:  # noqa: BLE001 - a failing task must not kill the worker
            log.warning("job=%s failed: %s", job.id, exc)
            broker.ack_failure(r, job, f"{type(exc).__name__}: {exc}")
        else:
            log.info("job=%s succeeded result=%r", job.id, result)
            broker.ack_success(r, job, result)
        finally:
            current.clear()


def main() -> None:
    parser = argparse.ArgumentParser(description="DistroQueue worker process")
    parser.add_argument("--id", dest="worker_id", default=None, help="worker id (default: auto)")
    parser.add_argument("--queue", default=config.DEFAULT_QUEUE)
    parser.add_argument("--tasks-module", default="tasks.demo_tasks")
    parser.add_argument("--redis-url", default=config.REDIS_URL)
    args = parser.parse_args()

    run(args.worker_id or make_worker_id(), args.queue, args.tasks_module, args.redis_url)


if __name__ == "__main__":
    main()
