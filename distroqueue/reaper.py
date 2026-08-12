"""Reaper process entrypoint: `python -m distroqueue.reaper`.

Standalone process, same philosophy as the worker and scheduler. Its one
job: periodically sweep every worker's processing list for jobs whose lock
has lapsed, and requeue them. This is the mechanism that makes "a worker
dies mid-job -> the job is detected as orphaned and requeued, not lost"
actually true, rather than just something the job model has fields for.

Kept as its own process rather than folded into the scheduler — see
ENGINEER_NOTES.md: Phase 2's scheduler and this reaper are operationally
similar (both periodic sweeps) but conceptually distinct (time-based retry
promotion vs. crash detection), and keeping them in separate files keeps
that distinction obvious to read, even though a production deployment
would likely combine them to reduce process count.
"""

from __future__ import annotations

import argparse
import logging
import time

from distroqueue import broker, config

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s"
)
log = logging.getLogger("distroqueue.reaper")


def run(redis_url: str) -> None:
    r = broker.get_redis(redis_url)
    log.info(
        "reaper starting | interval=%ss | lock_ttl=%ss",
        config.REAPER_INTERVAL_SECONDS, config.LOCK_TTL_SECONDS,
    )
    while True:
        reaped = broker.reap_orphaned_jobs(r)
        if reaped:
            log.warning("reaped %d orphaned job(s): %s", len(reaped), reaped)
        time.sleep(config.REAPER_INTERVAL_SECONDS)


def main() -> None:
    parser = argparse.ArgumentParser(description="DistroQueue reaper process")
    parser.add_argument("--redis-url", default=config.REDIS_URL)
    args = parser.parse_args()

    run(args.redis_url)


if __name__ == "__main__":
    main()
