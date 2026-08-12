"""Worker process entrypoint: `python -m distroqueue.worker`.

Deliberately a standalone process, not something spawned via Python's
`multiprocessing` — see ENGINEER_NOTES.md. Run as many of these as you want,
in as many terminals (or machines) as you want, all pointed at the same
Redis; that's the whole "distributed" in DistroQueue.

Single-threaded blocking loop: claim one job, run it, ack it, repeat. All
the interesting concurrency in this system is *across* worker processes,
coordinated through Redis — not inside one.
"""

from __future__ import annotations

import argparse
import importlib
import logging
import socket
import uuid

from distroqueue import broker, config
from distroqueue.registry import get_task

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s"
)
log = logging.getLogger("distroqueue.worker")


def make_worker_id() -> str:
    return f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


def run(worker_id: str, queue: str, tasks_module: str, redis_url: str) -> None:
    # Task modules register themselves via the @task decorator as a side
    # effect of being imported — the worker has to import them before it can
    # look anything up by name. This mirrors Celery's `-A`/`--include`.
    importlib.import_module(tasks_module)

    # Socket timeout must comfortably exceed the BLMOVE poll timeout — see
    # the docstring on broker.get_redis for why.
    r = broker.get_redis(redis_url, socket_timeout=config.WORKER_POLL_TIMEOUT_SECONDS + 10)
    log.info(
        "worker %s starting | queue=%s | tasks_module=%s", worker_id, queue, tasks_module
    )

    while True:
        job = broker.claim(r, queue, worker_id, timeout=config.WORKER_POLL_TIMEOUT_SECONDS)
        if job is None:
            continue  # poll timed out, nothing waiting — loop and block again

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
