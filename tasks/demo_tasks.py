"""Sample tasks used for manual testing, load testing, and chaos testing.
Not part of the DistroQueue library itself — this is "user code," kept
separate on purpose (see ENGINEER_NOTES.md): a real user of this project
would write a module exactly like this one for their own jobs.
"""

from __future__ import annotations

import random
import time

from distroqueue.registry import task


@task()
def add(a: float, b: float) -> float:
    return a + b


@task()
def slow_echo(message: str, delay: float = 1.0) -> str:
    time.sleep(delay)
    return message


@task()
def flaky(fail_rate: float = 0.5) -> str:
    """Fails at random. Used to exercise retry/backoff and the DLQ."""
    if random.random() < fail_rate:
        raise RuntimeError("flaky task rolled a failure")
    return "ok"


@task()
def always_fails() -> None:
    """Deterministic failure. Used to prove a job actually lands in the DLQ
    after exhausting max_attempts, without depending on random chance.
    """
    raise RuntimeError("this task always fails")
