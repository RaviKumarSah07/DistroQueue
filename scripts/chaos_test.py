"""Automated chaos test: hard-kill a worker mid-job and confirm a
*different* worker detects the orphan, requeues it, and finishes it.

Self-contained on purpose: launches its own worker/scheduler/reaper
subprocesses (capturing real PIDs directly from subprocess.Popen — no
log-parsing) and talks to the broker directly rather than through the HTTP
API, so the only thing under test is the coordination mechanism itself.
This rebuilds, as a script, a test that was first done by hand — see
ENGINEER_NOTES.md for why the first *manual* attempt at this produced a
false pass (a timing mistake in how it was driven, not a bug in
DistroQueue) and what changed here to make that class of mistake
impossible: everything happens inside one process's tight polling loop,
so there's no gap between separate steps for unaccounted latency to hide
in, and every wait condition is a real poll against Redis state, never a
fixed sleep-and-hope.

Exits 0 and prints PASS on success, exits 1 and prints exactly what went
wrong otherwise — a chaos test that can only ever print good news isn't
worth running.

Usage:
    python scripts/chaos_test.py
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, TypeVar

import psutil

from distroqueue import broker, config
from distroqueue.models import Job, JobState

PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUEUE = "chaos-test"
TASK_DELAY_SECONDS = 12
POLL_INTERVAL = 0.2
STARTUP_TIMEOUT = 10.0
DETECT_TIMEOUT = 10.0
RECOVERY_TIMEOUT = 60.0

# Fast lock/heartbeat/reaper timings so the test doesn't take minutes to
# prove the point — production defaults (config.py) are much larger.
FAST_ENV = {
    **os.environ,
    "DISTROQUEUE_LOCK_TTL": "3",
    "DISTROQUEUE_HEARTBEAT_TTL": "3",
    "DISTROQUEUE_HEARTBEAT_INTERVAL": "1",
    "DISTROQUEUE_REAPER_INTERVAL": "1",
    "DISTROQUEUE_SCHEDULER_INTERVAL": "1",
}

T = TypeVar("T")


def spawn(*module_args: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", *module_args],
        cwd=str(PROJECT_ROOT),
        env=FAST_ENV,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def wait_for(predicate: Callable[[], T | None], timeout: float) -> T | None:
    """Poll `predicate` until it returns a truthy value or `timeout`
    elapses. Every wait in this script goes through here — no bare sleeps
    standing in for "probably done by now."
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(POLL_INTERVAL)
    return None


def main() -> int:
    print("=== DistroQueue chaos test: hard-kill a worker mid-job ===")
    print(f"launching chaos-a, chaos-b, scheduler, reaper (queue={QUEUE!r}) ...")

    worker_a = spawn("distroqueue.worker", "--id", "chaos-a", "--queue", QUEUE)
    worker_b = spawn("distroqueue.worker", "--id", "chaos-b", "--queue", QUEUE)
    scheduler = spawn("distroqueue.scheduler", "--queue", QUEUE)
    reaper = spawn("distroqueue.reaper")
    procs_by_id = {"chaos-a": worker_a, "chaos-b": worker_b}
    all_procs = [worker_a, worker_b, scheduler, reaper]

    r = broker.get_redis(config.REDIS_URL)

    try:
        both_alive = wait_for(
            lambda: broker.is_worker_alive(r, "chaos-a")
            and broker.is_worker_alive(r, "chaos-b")
            or None,
            STARTUP_TIMEOUT,
        )
        if not both_alive:
            print("FAIL: workers did not come up (heartbeat) within the startup timeout")
            return 1

        job = Job(
            task_name="slow_echo", queue=QUEUE,
            kwargs={"message": "chaos-test-survivor", "delay": TASK_DELAY_SECONDS},
        )
        broker.enqueue(r, job)
        t_submit = time.time()
        print(f"submitted job={job.id} (slow_echo, delay={TASK_DELAY_SECONDS}s)")

        running_job = wait_for(
            lambda: (j := broker.load_job(r, job.id))
            and j.state == JobState.RUNNING
            and j,
            DETECT_TIMEOUT,
        )
        if running_job is None:
            print("FAIL: no worker claimed the job within the detect timeout")
            return 1

        killed_worker = running_job.worker_id
        t_claimed = time.time()
        print(f"claimed by worker={killed_worker} after {t_claimed - t_submit:.2f}s")

        victim_pid = procs_by_id[killed_worker].pid
        psutil.Process(victim_pid).kill()  # hard kill - no cooperation, no cleanup
        t_killed = time.time()
        print(f"hard-killed worker={killed_worker} (pid={victim_pid}) mid-execution")

        reassigned = wait_for(
            lambda: (j := broker.load_job(r, job.id))
            and j.worker_id != killed_worker
            and j.attempts >= 2
            and j,
            RECOVERY_TIMEOUT,
        )
        if reassigned is None:
            print("FAIL: job was never reassigned to a different worker")
            return 1
        t_reassigned = time.time()
        print(
            f"reassigned to worker={reassigned.worker_id} after "
            f"{t_reassigned - t_killed:.2f}s (attempt {reassigned.attempts})"
        )

        final = wait_for(
            lambda: (j := broker.load_job(r, job.id))
            and j.state in (JobState.SUCCEEDED, JobState.DEAD)
            and j,
            RECOVERY_TIMEOUT,
        )
        if final is None:
            print("FAIL: job never reached a terminal state after reassignment")
            return 1
        t_done = time.time()

        print()
        if final.state == JobState.SUCCEEDED and final.worker_id != killed_worker:
            print("PASS")
            print(f"  original worker : {killed_worker} (hard-killed mid-execution)")
            print(f"  recovered by    : {final.worker_id}")
            print(f"  attempts        : {final.attempts}")
            print(f"  last_error      : {final.last_error}")
            print(f"  result          : {final.result!r}")
            print(f"  detect+recover  : {t_reassigned - t_killed:.2f}s (kill -> reassigned)")
            print(f"  total time      : {t_done - t_submit:.2f}s (submit -> completed)")
            return 0

        print(f"FAIL: unexpected final state={final.state} worker={final.worker_id}")
        return 1
    finally:
        for p in all_procs:
            if p.poll() is None:
                try:
                    psutil.Process(p.pid).kill()
                except psutil.NoSuchProcess:
                    pass


if __name__ == "__main__":
    sys.exit(main())
